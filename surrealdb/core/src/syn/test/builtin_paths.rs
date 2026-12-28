//! Every builtin path and keyword relate-target parses, and an internal path parses only where
//! the settings admit it.

use surrealdb_expr::expr::builtin_paths::{PATHS, PathKind, is_internal};
use surrealdb_expr::parser::{self, ParserSettings};

#[test]
fn paths_parse() {
	let mut failures = Vec::new();
	for (path, (kind, _, _)) in PATHS.entries() {
		let path = path.into_inner();
		let source = match kind {
			PathKind::Constant(_) => format!("RETURN {path};"),
			PathKind::Function => format!("RETURN {path}(0);"),
		};
		if is_internal(path) {
			continue;
		}
		if let Err(e) = crate::syn::parse(&source) {
			failures.push(format!("`{path}` failed to parse: {e}"));
		}
	}
	assert!(
		failures.is_empty(),
		"builtin function/constant paths failed:\n{}",
		failures.join("\n")
	);
}

/// An internal path is refused in query text, without being suggested, and read back from stored
/// text and an import, under any spelling of its case.
#[test]
fn internal_paths_parse_only_where_admitted() {
	let mut failures = Vec::new();
	for (path, (kind, _, _)) in PATHS.entries() {
		let path = path.into_inner();
		if !is_internal(path) {
			continue;
		}
		assert!(matches!(kind, PathKind::Function), "`{path}` is internal but not a function");
		for spelled in [path.to_owned(), path.to_uppercase()] {
			let source = format!("RETURN {spelled}(0);");
			match crate::syn::parse(&source) {
				Ok(_) => failures.push(format!("`{spelled}` parsed as query text")),
				Err(e) if e.to_string().contains(&format!("`{path}`")) => {
					failures.push(format!("`{spelled}` was refused suggesting itself: {e}"))
				}
				Err(_) => {}
			}
			let import = ParserSettings {
				import: true,
				internal_paths: true,
				..ParserSettings::default()
			};
			for (name, settings) in
				[("stored text", ParserSettings::STORED_TEXT), ("import", import)]
			{
				if let Err(e) = parser::query_with_settings(&source, settings) {
					failures.push(format!("`{spelled}` failed to parse as {name}: {e:?}"));
				}
			}
		}
	}
	assert!(failures.is_empty(), "internal paths:\n{}", failures.join("\n"));
}

#[test]
fn keyword_relate_targets_parse() {
	let mut failures = Vec::new();
	for source in [
		"RELATE a:1->edge->sleep:b;",
		"RELATE sleep:a->sleep->sleep:b;",
		"RELATE sleep:b<-edge<-a:1;",
		"RELATE a:1->edge->(SELECT * FROM b);",
		"RELATE a:1->edge->SELECT * FROM b;",
	] {
		if let Err(e) = crate::syn::parse(source) {
			failures.push(format!("`{source}` failed to parse: {e}"));
		}
	}
	assert!(failures.is_empty(), "RELATE keyword targets failed:\n{}", failures.join("\n"));
}
