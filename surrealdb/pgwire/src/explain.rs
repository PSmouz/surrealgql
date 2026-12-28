//! `EXPLAIN (VERBOSE, FORMAT JSON) EXECUTE name[(arguments)]`: the plan of a statement the
//! connection holds prepared, asked for by a client that reads the columns a statement outputs
//! (a schema tool describing a query; Prisma's typed SQL).
//!
//! The statement is not run and nothing is costed. The answer is one row of the `json` column
//! `QUERY PLAN`, an array of one object whose `Plan` is a single `Result` node. With `VERBOSE`
//! the node lists the statement's output columns in `Output`, one entry per column, in the order
//! of its row description. That list is all the plan states about the statement: a client that
//! reads the join structure, the relations or the costs of a plan does not find them.
//!
//! Anything else an `EXPLAIN` can ask for is refused: a format other than JSON, an option that
//! needs the statement to run or to be costed, and a statement the connection does not hold in
//! the extended protocol.

use serde_json::{Value, json};
use surrealdb_pgsql::ast::stmt::{ExplainOption, Statement};

use crate::error::PgError;
use crate::statements::first_word;

/// The options of PostgreSQL's `EXPLAIN` that the plan does not carry out.
const UNSUPPORTED_OPTIONS: [&str; 10] = [
	"analyze",
	"costs",
	"buffers",
	"timing",
	"summary",
	"settings",
	"wal",
	"memory",
	"serialize",
	"generic_plan",
];

/// An `EXPLAIN [(options)] EXECUTE name[(arguments)]` statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ExplainExecute {
	/// The prepared statement the plan is asked of.
	pub(crate) name: String,
	/// How many arguments the `EXECUTE` lists. Their values play no part in a plan.
	pub(crate) arguments: usize,
	/// The option list as written.
	options: Vec<ExplainOption>,
}

/// What the options of an `EXPLAIN` ask of its plan.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Settings {
	/// Whether the plan lists the output columns of its node.
	pub(crate) verbose: bool,
}

impl ExplainExecute {
	/// The statement `query` is, when it is an `EXPLAIN` of an `EXECUTE`; `None` for any other
	/// statement.
	pub(crate) fn parse(query: &str) -> Option<Self> {
		if !first_word(query).eq_ignore_ascii_case("explain") {
			return None;
		}
		let Ok(Statement::Explain(explain)) = surrealdb_pgsql::parse_statement(query) else {
			return None;
		};
		let Statement::Execute(execute) = explain.statement.as_ref() else {
			return None;
		};
		Some(Self {
			name: execute.name.clone(),
			arguments: execute.params.len(),
			options: explain.options.clone(),
		})
	}

	/// What the options ask for, or the refusal of the ones the plan cannot carry out: only
	/// `FORMAT JSON` is answered, and `VERBOSE` is the one option that changes the plan.
	pub(crate) fn settings(&self) -> Result<Settings, PgError> {
		let mut verbose = false;
		let mut json = false;
		for option in &self.options {
			let name = option.name.to_ascii_lowercase();
			match name.as_str() {
				"verbose" => {
					verbose = option
						.boolean()
						.ok_or_else(|| PgError::new("42601", "verbose requires a Boolean value"))?;
				}
				"format" => {
					let Some(format) = &option.arg else {
						return Err(PgError::new("42601", "format requires a parameter"));
					};
					match format.to_ascii_lowercase().as_str() {
						"json" => json = true,
						"text" | "xml" | "yaml" => {
							return Err(PgError::feature_not_supported(format!(
								"EXPLAIN (FORMAT {}) of a prepared statement is not supported: \
								 only FORMAT JSON is",
								format.to_ascii_uppercase()
							)));
						}
						_ => {
							return Err(PgError::new(
								"22023",
								format!(
									"unrecognized value for EXPLAIN option \"format\": \"{format}\""
								),
							));
						}
					}
				}
				name if UNSUPPORTED_OPTIONS.contains(&name) => {
					return Err(PgError::feature_not_supported(format!(
						"EXPLAIN option {name} is not supported"
					)));
				}
				name => {
					return Err(PgError::new(
						"42601",
						format!("unrecognized EXPLAIN option \"{name}\""),
					));
				}
			}
		}
		if !json {
			return Err(PgError::feature_not_supported(
				"EXPLAIN of a prepared statement is supported only with FORMAT JSON",
			));
		}
		Ok(Settings {
			verbose,
		})
	}
}

/// The `QUERY PLAN` text of a statement that outputs `columns`.
pub(crate) fn plan_json(columns: &[String], settings: Settings) -> String {
	let mut node = json!({
		"Node Type": "Result",
		"Parallel Aware": false,
		"Async Capable": false,
	});
	if settings.verbose {
		node["Output"] = Value::Array(columns.iter().map(|c| Value::String(output(c))).collect());
	}
	json!([{ "Plan": node }]).to_string()
}

/// A column name as a plan prints it: quoted unless it is a plain lower-case name.
fn output(name: &str) -> String {
	let plain = name.chars().next().is_some_and(|c| c.is_ascii_lowercase() || c == '_')
		&& name.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
	if plain {
		name.to_owned()
	} else {
		format!("\"{}\"", name.replace('"', "\"\""))
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	fn explain(sql: &str) -> ExplainExecute {
		ExplainExecute::parse(sql).expect("an EXPLAIN of an EXECUTE")
	}

	fn refusal(sql: &str) -> (String, String) {
		let error = explain(sql).settings().expect_err("a refusal");
		(error.code.to_string(), error.message)
	}

	#[test]
	fn only_an_explain_of_an_execute_is_read() {
		assert!(ExplainExecute::parse("SELECT 1").is_none());
		assert!(ExplainExecute::parse("EXPLAIN SELECT 1").is_none());
		assert!(ExplainExecute::parse("EXPLAIN (FORMAT JSON) SELECT 1").is_none());
		let e = explain("explain (verbose, format json) execute s2(NULL, 1)");
		assert_eq!((e.name.as_str(), e.arguments), ("s2", 2));
		assert_eq!(explain("EXPLAIN (FORMAT JSON) EXECUTE s2").arguments, 0);
	}

	#[test]
	fn the_json_format_is_answered_with_or_without_verbose() {
		let verbose = explain("EXPLAIN (VERBOSE, FORMAT JSON) EXECUTE s2").settings().unwrap();
		assert!(verbose.verbose);
		let plain = explain("EXPLAIN (FORMAT json) EXECUTE s2").settings().unwrap();
		assert!(!plain.verbose);
		let off = explain("EXPLAIN (VERBOSE false, FORMAT 'JSON') EXECUTE s2").settings().unwrap();
		assert!(!off.verbose);
	}

	#[test]
	fn what_the_plan_cannot_carry_out_is_refused() {
		assert_eq!(refusal("EXPLAIN (FORMAT JSON, ANALYZE) EXECUTE s2").0, "0A000");
		assert_eq!(refusal("EXPLAIN (FORMAT JSON, COSTS off) EXECUTE s2").0, "0A000");
		assert_eq!(refusal("EXPLAIN (VERBOSE) EXECUTE s2").0, "0A000");
		assert_eq!(refusal("EXPLAIN (FORMAT TEXT) EXECUTE s2").0, "0A000");
		assert_eq!(refusal("EXPLAIN EXECUTE s2").0, "0A000");
		assert_eq!(refusal("EXPLAIN (FORMAT bogus) EXECUTE s2").0, "22023");
		assert_eq!(refusal("EXPLAIN (FORMAT) EXECUTE s2").0, "42601");
		assert_eq!(
			refusal("EXPLAIN (FORMAT JSON, VERBOSE maybe) EXECUTE s2"),
			("42601".to_string(), "verbose requires a Boolean value".to_string())
		);
		assert_eq!(
			refusal("EXPLAIN (FORMAT JSON, FROBNICATE) EXECUTE s2"),
			("42601".to_string(), "unrecognized EXPLAIN option \"frobnicate\"".to_string())
		);
	}

	#[test]
	fn the_plan_lists_the_output_columns_only_with_verbose() {
		let columns = ["id".to_string(), "favoriteAnimal".to_string(), "a b".to_string()];
		let verbose: Value = serde_json::from_str(&plan_json(
			&columns,
			Settings {
				verbose: true,
			},
		))
		.unwrap();
		assert_eq!(
			verbose,
			json!([{ "Plan": {
				"Node Type": "Result",
				"Parallel Aware": false,
				"Async Capable": false,
				"Output": ["id", "\"favoriteAnimal\"", "\"a b\""],
			}}])
		);
		let plain: Value = serde_json::from_str(&plan_json(
			&columns,
			Settings {
				verbose: false,
			},
		))
		.unwrap();
		assert!(plain[0]["Plan"].get("Output").is_none());
	}
}
