use arbitrary::{Arbitrary, Unstructured};
use rand::rngs::StdRng;
use rand::{RngCore, SeedableRng};
use surrealdb_types::ToSql;

use crate::parser::{ParserConfig, ParserSettings, Query, query_with_settings};

/// Draws queries from seeded random bytes and reports how many of them parse back
/// from their formatted text. A query with no statements formats as empty text,
/// which parses back trivially, so those are counted apart and not checked. Run
/// with `--nocapture` to see the failures.
#[test]
#[ignore = "exploratory: reports the parse-back rate of drawn queries"]
fn drawn_queries_parse_back() {
	let draws: usize = std::env::var("ARB_DRAWS").ok().and_then(|x| x.parse().ok()).unwrap_or(2000);
	let show: usize = std::env::var("ARB_SHOW").ok().and_then(|x| x.parse().ok()).unwrap_or(20);
	let mut rng = StdRng::seed_from_u64(0x5eed);
	let mut buf = vec![0u8; 4096];
	let (mut drawn, mut empty, mut failed, mut shown) = (0usize, 0usize, 0usize, 0usize);
	let mut lens = Vec::new();
	for _ in 0..draws {
		let len = (rng.next_u32() as usize % buf.len()) + 1;
		rng.fill_bytes(&mut buf[..len]);
		let Ok(query) = Query::arbitrary(&mut Unstructured::new(&buf[..len])) else {
			continue;
		};
		drawn += 1;
		if query.expressions.is_empty() {
			empty += 1;
			continue;
		}
		let text = query.to_sql();
		lens.push(text.len());
		let settings = ParserSettings::all_features(&ParserConfig::default());
		if let Err(e) = query_with_settings(&text, settings) {
			failed += 1;
			if shown < show {
				shown += 1;
				println!("---- FAILED: {e}\n{text}\n");
			}
		}
	}
	lens.sort_unstable();
	println!(
		"drawn {drawn}, empty {empty}, failed to parse {failed} of {}, text length median {} max {}",
		drawn - empty,
		lens.get(lens.len() / 2).copied().unwrap_or(0),
		lens.last().copied().unwrap_or(0),
	);
}
