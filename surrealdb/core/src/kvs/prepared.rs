//! The parsed statements of SurrealQL request texts a datastore has run, kept so that a text sent
//! again is not parsed again.
//!
//! Parsing a text depends on nothing but the text and the parser settings, which the datastore's
//! capabilities and parser configuration derive. So an entry is keyed by the text and holds the
//! capabilities it was parsed under: once the capabilities are replaced, the entry no longer
//! answers. The parser configuration is fixed for the life of the datastore. No entry depends on
//! the catalog, the session or the request's variables; what those decide is decided when the
//! statements are planned and run.
//!
//! Only a text whose statements are all compiled directly to plans is kept. A statement kept in
//! surface form (`USE`, `OPTION`, `BEGIN`, `LIVE` and the rest) is consumed and prepared per
//! request, so a text holding one is parsed each time. A kept statement is shared by every request
//! that sends its text, so it is never changed in place: a run that needs to change one, as
//! tracing does when it marks a plan's lookups, changes its own copy.

use std::sync::Arc;

use surrealdb_expr::parser::LogicalStatement;

use crate::dbs::{Capabilities, TopLevelStatement};

/// How many texts are kept.
const CAPACITY: usize = 1024;

/// The longest text kept, in bytes. A request text that is sent again is a statement an
/// application issues repeatedly, which is short; a long one is a script that runs once.
const MAX_TEXT: usize = 4096;

/// The parsed statements of one text.
struct Prepared {
	/// The capabilities the text was parsed under.
	capabilities: Arc<Capabilities>,
	statements: Box<[Arc<LogicalStatement>]>,
}

/// The parsed statements of the SurrealQL texts a datastore has run, by text.
pub(crate) struct PreparedTexts {
	cache: quick_cache::sync::Cache<Arc<str>, Arc<Prepared>>,
}

impl Default for PreparedTexts {
	fn default() -> Self {
		Self {
			cache: quick_cache::sync::Cache::new(CAPACITY),
		}
	}
}

impl PreparedTexts {
	/// The statements of `text`, if it was parsed under `capabilities` and kept.
	pub(crate) fn get(
		&self,
		text: &str,
		capabilities: &Arc<Capabilities>,
	) -> Option<Vec<TopLevelStatement>> {
		let prepared = self.cache.get(text)?;
		if !Arc::ptr_eq(&prepared.capabilities, capabilities) {
			return None;
		}
		Some(
			prepared
				.statements
				.iter()
				.map(|statement| TopLevelStatement::Surreal(Arc::clone(statement)))
				.collect(),
		)
	}

	/// Keep `statements` as the parse of `text` under `capabilities`, where every one of them is
	/// compiled to a plan and the text is short enough to be one sent again.
	pub(crate) fn keep(
		&self,
		text: &str,
		capabilities: Arc<Capabilities>,
		statements: &[TopLevelStatement],
	) {
		if text.len() > MAX_TEXT {
			return;
		}
		let Some(statements) = statements
			.iter()
			.map(|statement| match statement {
				TopLevelStatement::Surreal(statement) => Some(Arc::clone(statement)),
				TopLevelStatement::Ast(_) | TopLevelStatement::Plan(_) => None,
			})
			.collect::<Option<Box<[_]>>>()
		else {
			return;
		};
		self.cache.insert(
			Arc::from(text),
			Arc::new(Prepared {
				capabilities,
				statements,
			}),
		);
	}
}

#[cfg(test)]
mod tests {
	use std::sync::Arc;

	use crate::dbs::{Capabilities, TopLevelStatement};
	use crate::kvs::Datastore;

	/// The shared statements of `statements`, by address: a text served from the cache answers
	/// the same statements as the parse it kept.
	fn addresses(statements: &[TopLevelStatement]) -> Vec<Option<usize>> {
		statements
			.iter()
			.map(|statement| match statement {
				TopLevelStatement::Surreal(statement) => Some(Arc::as_ptr(statement) as usize),
				TopLevelStatement::Ast(_) | TopLevelStatement::Plan(_) => None,
			})
			.collect()
	}

	/// A text of statements compiled to plans is parsed once and served again; a capabilities
	/// change parses it anew; a text holding a surface statement, or one longer than a text sent
	/// again, is parsed every time.
	#[tokio::test]
	async fn a_text_sent_again_is_served_from_its_parse() {
		let ds = Datastore::new("memory").await.unwrap();
		let text = "SELECT * FROM $_record_id; SELECT * FROM person WHERE age > 3";
		let first = addresses(&ds.parse_surrealql(text).unwrap());
		assert!(first.iter().all(Option::is_some), "both statements compile to plans");
		assert_eq!(addresses(&ds.parse_surrealql(text).unwrap()), first, "served from the cache");

		ds.set_capabilities(Capabilities::all()).unwrap();
		let reparsed = addresses(&ds.parse_surrealql(text).unwrap());
		assert_ne!(reparsed, first, "parsed anew under the new capabilities");
		assert_eq!(addresses(&ds.parse_surrealql(text).unwrap()), reparsed);

		let surface = "USE NS test; SELECT * FROM person";
		assert_ne!(
			addresses(&ds.parse_surrealql(surface).unwrap()),
			addresses(&ds.parse_surrealql(surface).unwrap()),
			"a text holding a surface statement is not kept",
		);

		let long = format!("SELECT * FROM person WHERE name = '{}'", "x".repeat(super::MAX_TEXT));
		assert_ne!(
			addresses(&ds.parse_surrealql(&long).unwrap()),
			addresses(&ds.parse_surrealql(&long).unwrap()),
			"a long text is not kept",
		);
	}
}
