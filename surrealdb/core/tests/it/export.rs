//! How an export groups records into `INSERT` statements.
//!
//! An import runs one statement per transaction, so the grouping the exporter
//! chooses is what sets transaction size on the way back in. These tests pin the
//! grouping against the two things that decide it — the configured scan batch and
//! the table's index set — and check that changing it leaves the data identical.

use std::sync::Arc;

use anyhow::Result;
use surrealdb_core::dbs::Session;
use surrealdb_core::kvs::Datastore;
use surrealdb_iam::{Actor, Auth, Level, Role};
use surrealdb_rpc::capabilities::{Capabilities, Targets};
use surrealdb_types::Value;

use crate::helpers::new_ns_db;

/// Builds a memory datastore, optionally overriding `export_batch_size`.
async fn ds_with_batch_size(batch: Option<usize>) -> Result<Arc<Datastore>> {
	let mut builder = Datastore::builder().with_capabilities(Capabilities::all());
	if let Some(batch) = batch {
		builder = builder.with_config(
			surrealdb_cnf::ConfigMap::empty()
				.with_key_value("export_batch_size", batch.to_string()),
		);
	}
	let ds = builder.build_with_path("memory").await?;
	new_ns_db(&ds, "test", "test").await?;
	Ok(ds)
}

/// Builds a memory datastore for a fixture that stores a file value.
async fn ds_with_files() -> Result<Arc<Datastore>> {
	let caps = Capabilities::all();
	let ds = Datastore::builder().with_capabilities(caps).build_with_path("memory").await?;
	new_ns_db(&ds, "test", "test").await?;
	Ok(ds)
}

/// Builds a memory datastore that enforces `transaction_max_write_keys`,
/// optionally overriding `export_batch_size` as well.
async fn ds_with_batch_and_write_keys_limit(
	batch: Option<usize>,
	limit: usize,
) -> Result<Arc<Datastore>> {
	let mut cfg = surrealdb_cnf::ConfigMap::empty()
		.with_key_value("transaction_max_write_keys", limit.to_string());
	if let Some(batch) = batch {
		cfg = cfg.with_key_value("export_batch_size", batch.to_string());
	}
	let ds = Datastore::builder()
		.with_capabilities(Capabilities::all())
		.with_config(cfg)
		.build_with_path("memory")
		.await?;
	new_ns_db(&ds, "test", "test").await?;
	Ok(ds)
}

/// Builds a memory datastore that enforces `transaction_max_write_keys`, for the
/// import side of a round trip.
async fn ds_with_write_keys_limit(limit: usize) -> Result<Arc<Datastore>> {
	ds_with_batch_and_write_keys_limit(None, limit).await
}

/// Exports the whole database as text.
async fn export_text(ds: &Datastore, ses: &Session) -> Result<String> {
	let (tx, rx) = surrealdb_core::channel::bounded::<Vec<u8>>(16);
	let task = ds.export(ses, tx).await?;
	let collector = tokio::spawn(async move {
		let mut out = Vec::new();
		while let Ok(chunk) = rx.recv().await {
			out.extend_from_slice(&chunk);
		}
		out
	});
	task.await?;
	Ok(String::from_utf8(collector.await?)?)
}

/// The number of records each `INSERT [ … ];` line in an export carries.
fn insert_group_sizes(sql: &str) -> Vec<usize> {
	sql.lines()
		.filter(|l| l.starts_with("INSERT [ "))
		// Records are rendered as `{ … }` objects joined by `, `, and the padded
		// field values in these fixtures hold no braces, so counting openers
		// counts records.
		.map(|l| l.matches('{').count())
		.collect()
}

/// The number of edge records each `INSERT RELATION [ … ];` line in an export
/// carries.
fn insert_relation_group_sizes(sql: &str) -> Vec<usize> {
	sql.lines()
		.filter(|l| l.starts_with("INSERT RELATION [ "))
		.map(|l| l.matches('{').count())
		.collect()
}

/// Seeds with a document long enough that a full-text index over it costs
/// meaningfully more than the record itself, which is the case where grouping has
/// to tighten. A short field would correctly leave the grouping at the cap.
async fn seed(ds: &Datastore, ses: &Session, schema: &str, records: usize) -> Result<()> {
	seed_with_terms(ds, ses, schema, records, 100).await
}

/// Seeds `records` rows whose `bio` holds `terms` distinct words, so a test can
/// vary how many keys a full-text index writes per record.
async fn seed_with_terms(
	ds: &Datastore,
	ses: &Session,
	schema: &str,
	records: usize,
	terms: usize,
) -> Result<()> {
	ds.execute(schema, ses, None).await?;
	for i in 0..records {
		let bio: Vec<String> = (0..terms).map(|t| format!("w{t}")).collect();
		let sql = format!("CREATE person:{i} SET bio = '{}'", bio.join(" "));
		let mut res = ds.execute(&sql, ses, None).await?;
		res.remove(0).result?;
	}
	Ok(())
}

/// Seeds `records` rows whose `bio` words are unique to the row, so the group's
/// distinct vocabulary grows with every record it carries.
///
/// This is the shape with no slack in it. When rows share their words, one
/// delta-log key covers the whole group and the per-term estimate is far above
/// what the group writes; when they share none, the estimate is exactly met and
/// anything it leaves out is a group that overruns.
async fn seed_with_unique_terms(
	ds: &Datastore,
	ses: &Session,
	schema: &str,
	records: usize,
	terms: usize,
) -> Result<()> {
	ds.execute(schema, ses, None).await?;
	for i in 0..records {
		let bio: Vec<String> = (0..terms).map(|t| format!("r{i}w{t}")).collect();
		let sql = format!("CREATE person:{i} SET bio = '{}'", bio.join(" "));
		ds.execute(&sql, ses, None).await?.remove(0).result?;
	}
	Ok(())
}

const FULLTEXT_SCHEMA: &str = "DEFINE TABLE person SCHEMALESS;
	 DEFINE ANALYZER ab TOKENIZERS blank FILTERS lowercase;
	 DEFINE INDEX ix_bio ON person FIELDS bio FULLTEXT ANALYZER ab BM25";

/// With no index, records write few keys, so the grouping stays at the
/// configured scan batch and nothing tightens it.
#[tokio::test]
async fn plain_table_groups_at_the_configured_batch() -> Result<()> {
	let ds = ds_with_batch_size(Some(10)).await?;
	let ses = Session::owner().with_ns("test").with_db("test");
	seed(&ds, &ses, "DEFINE TABLE person SCHEMALESS", 25).await?;

	let sql = export_text(&ds, &ses).await?;
	// 25 records at a batch of 10: the scan bound is what splits them.
	assert_eq!(insert_group_sizes(&sql), vec![10, 10, 5], "{sql}");
	Ok(())
}

/// A full-text index makes each record write keys in proportion to its distinct
/// term count, so the same records are grouped far more tightly than the scan
/// batch would group them.
#[tokio::test]
async fn full_text_table_groups_more_tightly_than_the_batch() -> Result<()> {
	let ds = ds_with_batch_size(Some(1000)).await?;
	let ses = Session::owner().with_ns("test").with_db("test");
	// Enough terms that the key budget is comfortably what splits these records,
	// with headroom either way. A fixture sized to only just clear the bound flips
	// on any retune of the per-term estimate instead of on the behaviour it pins.
	seed_with_terms(&ds, &ses, FULLTEXT_SCHEMA, 200, 300).await?;

	let sql = export_text(&ds, &ses).await?;
	let groups = insert_group_sizes(&sql);
	let largest = *groups.iter().max().expect("the export must carry records");
	assert!(
		largest < 100,
		"a full-text table must group far below the 1000-record scan batch, got {groups:?}"
	);
	assert_eq!(groups.iter().sum::<usize>(), 200, "every record must still be exported");
	Ok(())
}

/// A full-text index writes per distinct term, so how many keys a record costs
/// scales with its document length. The grouping has to follow that: the same
/// row count over longer documents must be split into more statements.
///
/// This is what a fixed per-index allowance cannot do — it would hand both
/// tables the same grouping and leave the long-document one with the oversized
/// transaction that grouping exists to avoid.
#[tokio::test]
async fn grouping_follows_document_length() -> Result<()> {
	let mut sizes = Vec::new();
	for terms in [10usize, 600] {
		let ds = ds_with_batch_size(Some(1000)).await?;
		let ses = Session::owner().with_ns("test").with_db("test");
		seed_with_terms(&ds, &ses, FULLTEXT_SCHEMA, 60, terms).await?;
		let sql = export_text(&ds, &ses).await?;
		let groups = insert_group_sizes(&sql);
		assert_eq!(groups.iter().sum::<usize>(), 60, "every record must still be exported");
		sizes.push(*groups.iter().max().expect("the export must carry records"));
	}
	let (short_docs, long_docs) = (sizes[0], sizes[1]);
	assert!(
		long_docs < short_docs,
		"longer documents must group more tightly: \
		 {short_docs} for 10 terms vs {long_docs} for 600"
	);
	Ok(())
}

/// A plain index over an array field writes one entry per element, so a record
/// holding a long array costs far more keys than its field count suggests. The
/// grouping has to follow the array length, not the index count.
#[tokio::test]
async fn grouping_follows_array_index_fan_out() -> Result<()> {
	const SCHEMA: &str = "DEFINE TABLE person SCHEMALESS;
		 DEFINE INDEX ix_tags ON person FIELDS tags";
	let mut sizes = Vec::new();
	for tags in [1usize, 400] {
		let ds = ds_with_batch_size(Some(1000)).await?;
		let ses = Session::owner().with_ns("test").with_db("test");
		ds.execute(SCHEMA, &ses, None).await?;
		for i in 0..40 {
			let list: Vec<String> = (0..tags).map(|t| format!("'t{t}'")).collect();
			let sql = format!("CREATE person:{i} SET tags = [{}]", list.join(", "));
			ds.execute(&sql, &ses, None).await?.remove(0).result?;
		}
		let sql = export_text(&ds, &ses).await?;
		let groups = insert_group_sizes(&sql);
		assert_eq!(groups.iter().sum::<usize>(), 40, "every record must still be exported");
		sizes.push(*groups.iter().max().expect("the export must carry records"));
	}
	let (scalar_ish, fanned_out) = (sizes[0], sizes[1]);
	assert_eq!(scalar_ish, 40, "a one-element array must not tighten the grouping");
	assert!(
		fanned_out < scalar_ish,
		"a 400-element array must group more tightly: {scalar_ish} vs {fanned_out}"
	);
	Ok(())
}

/// Grouping is a transport concern: re-importing an export must reproduce the
/// same records however its `INSERT` lines were split.
#[tokio::test]
async fn regrouped_export_round_trips() -> Result<()> {
	let source = ds_with_batch_size(Some(1000)).await?;
	let ses = Session::owner().with_ns("test").with_db("test");
	seed_with_terms(&source, &ses, FULLTEXT_SCHEMA, 120, 400).await?;
	let sql = export_text(&source, &ses).await?;
	assert!(insert_group_sizes(&sql).len() > 1, "the fixture must exercise several groups");

	// Replay into a fresh datastore and compare what came back. The target arms the
	// write-cardinality guard at the budget the grouping is sized against, so a
	// statement that writes more keys than the exporter estimated fails here rather
	// than passing on the estimate being unenforced. That is the whole point of
	// sizing by keys: a group has to fit the transaction it becomes.
	let target = ds_with_write_keys_limit(20_000).await?;
	let mut res = target.execute(&sql, &ses, None).await?;
	for r in res.drain(..) {
		r.result?;
	}

	const COUNT: &str = "SELECT VALUE count() FROM person GROUP ALL";
	let source_count = source.execute(COUNT, &ses, None).await?.remove(0).result?;
	let target_count = target.execute(COUNT, &ses, None).await?.remove(0).result?;
	assert_eq!(source_count, target_count);

	// The full-text index has to answer on the replayed side too, which is what
	// proves the regrouped statements rebuilt index state rather than just rows.
	const MATCHES: &str = "SELECT VALUE count() FROM person WHERE bio @@ 'w0' GROUP ALL";
	let hits = target.execute(MATCHES, &ses, None).await?.remove(0).result?;
	assert_eq!(hits, source.execute(MATCHES, &ses, None).await?.remove(0).result?);
	assert_ne!(hits, Value::None, "the replayed full-text index must match");
	Ok(())
}

/// A group has to fit the transaction it becomes, at the vocabulary where the
/// estimate has no slack: records sharing no words, so every term costs a
/// delta-log key of its own.
///
/// Anything the estimate leaves out of a *record's* cost shows up here: charging
/// only per term — as though the term allowance also covered the record, doc-id,
/// term-map and document-length keys — puts one extra record in each group, which
/// is enough to overrun the budget the group was sized for.
///
/// Records of uniform length; [`skewed_full_text_document_lengths_fit_their_own_import`]
/// covers a table whose vocabulary is concentrated in a few long tail documents.
#[tokio::test]
async fn a_disjoint_vocabulary_group_fits_its_own_import() -> Result<()> {
	let source = ds_with_batch_size(Some(1000)).await?;
	let ses = Session::owner().with_ns("test").with_db("test");
	seed_with_unique_terms(&source, &ses, FULLTEXT_SCHEMA, 70, 300).await?;
	let sql = export_text(&source, &ses).await?;
	let groups = insert_group_sizes(&sql);
	assert!(groups.len() > 1, "the fixture must split into groups the budget decides");

	let target = ds_with_write_keys_limit(20_000).await?;
	let mut res = target.execute(&sql, &ses, None).await?;
	for r in res.drain(..) {
		r.result.map_err(|e| {
			anyhow::anyhow!(
				"a group the exporter sized must import within the budget: {e} ({groups:?})"
			)
		})?;
	}

	const COUNT: &str = "SELECT VALUE count() FROM person GROUP ALL";
	assert_eq!(
		target.execute(COUNT, &ses, None).await?.remove(0).result?,
		source.execute(COUNT, &ses, None).await?.remove(0).result?,
	);
	Ok(())
}

/// A full-text table with skewed document lengths — 992 one-token records
/// followed by 8 records of 10,000 distinct tokens — must bound each emitted
/// `INSERT` by the actual records it carries rather than the table-wide mean.
#[tokio::test]
async fn skewed_full_text_document_lengths_fit_their_own_import() -> Result<()> {
	let source = ds_with_batch_size(Some(1000)).await?;
	let ses = Session::owner().with_ns("test").with_db("test");
	source.execute(FULLTEXT_SCHEMA, &ses, None).await?;

	for chunk_start in (0..992usize).step_by(248) {
		let rows: Vec<String> = (chunk_start..chunk_start + 248)
			.map(|i| format!("{{ id: person:{i}, bio: 'r{i}w0' }}"))
			.collect();
		let sql = format!("INSERT [ {} ] RETURN NONE", rows.join(", "));
		source.execute(&sql, &ses, None).await?.remove(0).result?;
	}
	for i in 992..1000usize {
		let mut bio = String::with_capacity(110_000);
		for t in 0..10_000usize {
			if t > 0 {
				bio.push(' ');
			}
			use std::fmt::Write as _;
			let _ = write!(bio, "r{i}w{t}");
		}
		let sql = format!("CREATE person:{i} SET bio = '{bio}' RETURN NONE");
		source.execute(&sql, &ses, None).await?.remove(0).result?;
	}

	let sql = export_text(&source, &ses).await?;
	let groups = insert_group_sizes(&sql);
	assert_eq!(groups.iter().sum::<usize>(), 1000, "every record must be exported: {groups:?}");
	assert!(
		groups.len() >= 8,
		"two 10,000-term documents cannot share a 20,000-key statement: {groups:?}"
	);

	let target = ds_with_write_keys_limit(20_000).await?;
	for r in target.import(&sql, &ses).await? {
		r.result.map_err(|e| {
			anyhow::anyhow!(
				"skewed full-text export must import within the 20,000-key guard: {e} ({groups:?})"
			)
		})?;
	}

	const COUNT: &str = "SELECT VALUE count() FROM ONLY person GROUP ALL";
	assert_eq!(
		target.execute(COUNT, &ses, None).await?.remove(0).result?,
		Value::Number(surrealdb_types::Number::Int(1000)),
	);
	for probe in ["r0w0", "r999w9999"] {
		let query =
			format!("SELECT VALUE count() FROM ONLY person WHERE bio @@ '{probe}' GROUP ALL");
		assert_eq!(
			target.execute(&query, &ses, None).await?.remove(0).result?,
			Value::Number(surrealdb_types::Number::Int(1)),
			"full-text lookup for `{probe}` must match after import"
		);
	}
	Ok(())
}

/// An array-valued index whose first 8 records hold 1-element arrays and whose
/// remaining 200 records hold 500-element arrays must price every record rather
/// than extrapolating from the head of the scan batch.
#[tokio::test]
async fn skewed_array_index_fan_out_after_head_fits_its_own_import() -> Result<()> {
	let source = ds_with_batch_size(Some(1000)).await?;
	let ses = Session::owner().with_ns("test").with_db("test");
	for r in source
		.execute(
			"DEFINE TABLE person SCHEMALESS;
			 DEFINE INDEX ix_tags ON person FIELDS tags;",
			&ses,
			None,
		)
		.await?
	{
		r.result?;
	}

	for i in 0..8usize {
		let sql = format!("CREATE person:{i} SET tags = ['r{i}t0'] RETURN NONE");
		source.execute(&sql, &ses, None).await?.remove(0).result?;
	}
	for chunk_start in (8..208usize).step_by(10) {
		let rows: Vec<String> = (chunk_start..chunk_start + 10)
			.map(|i| {
				let tags: Vec<String> = (0..500usize).map(|t| format!("'r{i}t{t}'")).collect();
				format!("{{ id: person:{i}, tags: [{}] }}", tags.join(", "))
			})
			.collect();
		let sql = format!("INSERT [ {} ] RETURN NONE", rows.join(", "));
		source.execute(&sql, &ses, None).await?.remove(0).result?;
	}

	let sql = export_text(&source, &ses).await?;
	let groups = insert_group_sizes(&sql);
	assert_eq!(groups.iter().sum::<usize>(), 208, "every record must be exported: {groups:?}");
	assert!(
		groups.len() > 1,
		"200 records of 500-element indexed arrays after 8 scalar-ish records must split: {groups:?}"
	);

	let target = ds_with_write_keys_limit(20_000).await?;
	for r in target.import(&sql, &ses).await? {
		r.result.map_err(|e| {
			anyhow::anyhow!(
				"skewed array fan-out export must import within the 20,000-key guard: {e} \
				 ({groups:?})"
			)
		})?;
	}

	const COUNT: &str = "SELECT VALUE count() FROM ONLY person GROUP ALL";
	assert_eq!(
		target.execute(COUNT, &ses, None).await?.remove(0).result?,
		Value::Number(surrealdb_types::Number::Int(208)),
	);
	let hit = target
		.execute("SELECT VALUE id FROM person WHERE tags CONTAINS 'r207t499'", &ses, None)
		.await?
		.remove(0)
		.result?;
	assert_eq!(hit, surrealdb_core::syn::value("[person:207]")?);
	Ok(())
}

/// A relation table (`RELATE` / `INSERT RELATION`) writes four graph adjacency
/// keys (and optional inline edge caches) on top of the edge record and its
/// indexes, so grouping near the write-key boundary must price those graph keys
/// on every edge.
#[tokio::test]
async fn indexed_relation_table_near_budget_fits_its_own_import() -> Result<()> {
	let source = ds_with_batch_size(Some(1000)).await?;
	let ses = Session::owner().with_ns("test").with_db("test");
	for r in source
		.execute(
			"DEFINE TABLE person SCHEMALESS;
			 DEFINE TABLE wrote TYPE RELATION FROM person TO person;
			 DEFINE ANALYZER ab TOKENIZERS blank FILTERS lowercase;
			 DEFINE INDEX ix_note ON wrote FIELDS note FULLTEXT ANALYZER ab BM25;
			 DEFINE TABLE tagged TYPE RELATION FROM person TO person;
			 DEFINE INDEX ix_tags ON tagged FIELDS tags;
			 CREATE person:a, person:b RETURN NONE;",
			&ses,
			None,
		)
		.await?
	{
		r.result?;
	}

	// 1,000 full-text edges with 14 unique terms each: without pricing the 4
	// graph keys, each edge looks like 20 keys (998 per group -> ~22,954 actual
	// keys written on re-import) and trips the 20,000-key guard.
	for chunk_start in (0..1000usize).step_by(100) {
		let rows: Vec<String> = (chunk_start..chunk_start + 100)
			.map(|i| {
				let words: Vec<String> = (0..14usize).map(|t| format!("e{i}w{t}")).collect();
				format!(
					"{{ id: wrote:{i}, in: person:a, out: person:b, note: '{}' }}",
					words.join(" ")
				)
			})
			.collect();
		let sql = format!("INSERT RELATION [ {} ] RETURN NONE", rows.join(", "));
		source.execute(&sql, &ses, None).await?.remove(0).result?;
	}

	// Also cover a value-indexed relation table near the boundary (1,000 edges
	// with 18 indexed tags each: 1 + 4 + 2 + 18 = 25 actual keys/edge).
	for chunk_start in (0..1000usize).step_by(100) {
		let rows: Vec<String> = (chunk_start..chunk_start + 100)
			.map(|i| {
				let tags: Vec<String> = (0..18usize).map(|t| format!("'g{i}t{t}'")).collect();
				format!(
					"{{ id: tagged:{i}, in: person:a, out: person:b, tags: [{}] }}",
					tags.join(", ")
				)
			})
			.collect();
		let sql = format!("INSERT RELATION [ {} ] RETURN NONE", rows.join(", "));
		source.execute(&sql, &ses, None).await?.remove(0).result?;
	}

	let sql = export_text(&source, &ses).await?;
	let groups = insert_relation_group_sizes(&sql);
	assert_eq!(groups.iter().sum::<usize>(), 2000, "every edge must be exported: {groups:?}");
	assert!(
		groups.len() >= 4,
		"both 1,000-edge relation tables must split across `INSERT RELATION` statements: \
		 {groups:?}"
	);

	let target = ds_with_write_keys_limit(20_000).await?;
	for r in target.import(&sql, &ses).await? {
		r.result.map_err(|e| {
			anyhow::anyhow!(
				"indexed relation export must import within the 20,000-key guard: {e} ({groups:?})"
			)
		})?;
	}

	for query in [
		"SELECT VALUE count() FROM wrote GROUP ALL",
		"SELECT VALUE count() FROM tagged GROUP ALL",
		"SELECT VALUE count(->wrote->person) FROM ONLY person:a",
		"SELECT VALUE count(<-wrote<-person) FROM ONLY person:b",
		"SELECT VALUE count(->tagged->person) FROM ONLY person:a",
		"SELECT VALUE count() FROM wrote WHERE note @@ 'e999w13' GROUP ALL",
		"SELECT VALUE count() FROM tagged WHERE tags CONTAINS 'g999t17' GROUP ALL",
	] {
		let restored = target.execute(query, &ses, None).await?.remove(0).result?;
		assert_eq!(
			restored,
			source.execute(query, &ses, None).await?.remove(0).result?,
			"mismatch on `{query}` after relation import"
		);
	}
	Ok(())
}

/// A deployment configured with `transaction_max_write_keys` below the default
/// 20,000 ceiling must clamp its export grouping to that configured guard so it
/// can re-import its own dump without failing.
#[tokio::test]
async fn export_respects_configured_transaction_max_write_keys() -> Result<()> {
	const LIMIT: usize = 5_000;
	let source = ds_with_batch_and_write_keys_limit(Some(1000), LIMIT).await?;
	let ses = Session::owner().with_ns("test").with_db("test");
	// 60 records of 200 unique full-text terms (~12,360 keys total): comfortably
	// within the default 20,000 ceiling as a single `INSERT`, so an exporter that
	// ignores `transaction_max_write_keys = 5_000` emits one statement that fails
	// on re-import into the same deployment configuration.
	seed_with_unique_terms(&source, &ses, FULLTEXT_SCHEMA, 60, 200).await?;

	let sql = export_text(&source, &ses).await?;
	let groups = insert_group_sizes(&sql);
	assert_eq!(groups.iter().sum::<usize>(), 60, "every record must be exported: {groups:?}");
	assert!(
		groups.len() >= 3,
		"60 records of 200 unique terms (~12,360 keys) must split under a 5,000-key guard: \
		 {groups:?}"
	);

	let target = ds_with_write_keys_limit(LIMIT).await?;
	for r in target.import(&sql, &ses).await? {
		r.result.map_err(|e| {
			anyhow::anyhow!(
				"export from a datastore with `transaction_max_write_keys = {LIMIT}` must import \
				 under the same guard: {e} ({groups:?})"
			)
		})?;
	}

	const COUNT: &str = "SELECT VALUE count() FROM ONLY person GROUP ALL";
	assert_eq!(
		target.execute(COUNT, &ses, None).await?.remove(0).result?,
		Value::Number(surrealdb_types::Number::Int(60)),
	);
	let hit = target
		.execute(
			"SELECT VALUE count() FROM ONLY person WHERE bio @@ 'r59w199' GROUP ALL",
			&ses,
			None,
		)
		.await?
		.remove(0)
		.result?;
	assert_eq!(hit, Value::Number(surrealdb_types::Number::Int(1)));
	Ok(())
}

/// An export orders tables by name, so an `ENFORCED` relation whose table name
/// sorts before its endpoints' is replayed while those endpoints are still
/// missing. The restore must keep the graph anyway: enforcement is an admission
/// check on the write path, and an export is replayed as a whole.
///
/// `knows` sorting before `person` is the canonical naming, so this is the
/// ordinary case rather than a contrived one.
#[tokio::test]
async fn enforced_relation_survives_a_self_restore() -> Result<()> {
	let source = ds_with_batch_size(None).await?;
	let ses = Session::owner().with_ns("test").with_db("test");
	let mut res = source
		.execute(
			"DEFINE TABLE person SCHEMALESS;
			 DEFINE TABLE knows TYPE RELATION FROM person TO person ENFORCED;
			 CREATE person:a, person:b;
			 RELATE person:a->knows->person:b;",
			&ses,
			None,
		)
		.await?;
	for r in res.drain(..) {
		r.result?;
	}

	let sql = export_text(&source, &ses).await?;
	let tables: Vec<&str> = sql.lines().filter(|l| l.starts_with("-- TABLE: ")).collect();
	assert_eq!(
		tables,
		["-- TABLE: knows", "-- TABLE: person"],
		"the fixture must export the edge table before its endpoints"
	);

	// Every statement has to succeed: a restore that reports one rejected
	// `INSERT RELATION` among thousands of accepted lines is how this went
	// unnoticed, so the assertion is on the statements, not just the outcome.
	let target = ds_with_batch_size(None).await?;
	let mut res = target.execute(&sql, &ses, None).await?;
	for r in res.drain(..) {
		r.result?;
	}

	for query in [
		"SELECT VALUE count() FROM knows GROUP ALL",
		"SELECT VALUE ->knows->person FROM person:a",
		"SELECT VALUE <-knows<-person FROM person:b",
	] {
		let restored = target.execute(query, &ses, None).await?.remove(0).result?;
		assert_ne!(restored, Value::None, "`{query}` found nothing after the restore");
		assert_eq!(restored, source.execute(query, &ses, None).await?.remove(0).result?);
	}

	// Deferring the check must not disable it: the restored table still
	// refuses a new edge to a record that does not exist.
	let err = target
		.execute("RELATE person:a->knows->person:missing", &ses, None)
		.await?
		.remove(0)
		.result
		.expect_err("the restored table must still enforce its endpoints");
	assert!(err.to_string().contains("person:missing"), "unexpected error: {err}");
	Ok(())
}

/// Seeds `targets` referenced records and `records` referring ones, each holding
/// every target in one `array<record<…>>` `REFERENCE` field.
///
/// The referring table is named so it sorts before the referenced one, which is
/// the order an export emits and therefore the order the keys are written in.
async fn seed_referring_records(
	ds: &Datastore,
	ses: &Session,
	targets: usize,
	records: usize,
) -> Result<()> {
	const SCHEMA: &str = "DEFINE TABLE zz_person SCHEMALESS;
		 DEFINE TABLE aa_comment SCHEMALESS;
		 DEFINE FIELD authors ON aa_comment TYPE array<record<zz_person>> REFERENCE";
	ds.execute(SCHEMA, ses, None).await?;
	for i in 0..targets {
		ds.execute(&format!("CREATE zz_person:{i}"), ses, None).await?.remove(0).result?;
	}
	let authors: Vec<String> = (0..targets).map(|i| format!("zz_person:{i}")).collect();
	let authors = authors.join(", ");
	for i in 0..records {
		let sql = format!("CREATE aa_comment:{i} SET authors = [{authors}]");
		ds.execute(&sql, ses, None).await?.remove(0).result?;
	}
	Ok(())
}

/// The number of referring records each `INSERT` line of the fixture above
/// carries, ignoring the referenced table's own lines.
fn referring_group_sizes(sql: &str) -> Vec<usize> {
	sql.lines()
		.filter(|l| l.starts_with("INSERT ["))
		.map(|l| l.matches("id: aa_comment:").count())
		.filter(|n| *n > 0)
		.collect()
}

/// A `REFERENCE` field writes one back-reference key per record id it holds, and
/// those keys are written on the import path like any other. So a record whose
/// reference field names many ids costs far more keys than its field count
/// suggests, and the grouping has to follow the id count the same way it follows
/// an array index's fan-out.
///
/// The target arms the write-cardinality guard at the budget the grouping is
/// sized against, so a group charged as though its references were free fails
/// here rather than passing on the estimate being unenforced.
#[tokio::test]
async fn a_reference_bearing_group_fits_its_own_import() -> Result<()> {
	let source = ds_with_batch_size(Some(1000)).await?;
	let ses = Session::owner().with_ns("test").with_db("test");
	seed_referring_records(&source, &ses, 200, 120).await?;

	let sql = export_text(&source, &ses).await?;
	let groups = referring_group_sizes(&sql);

	let target = ds_with_write_keys_limit(20_000).await?;
	let mut res = target.execute(&sql, &ses, None).await?;
	for r in res.drain(..) {
		r.result.map_err(|e| {
			anyhow::anyhow!(
				"a group the exporter sized must import within the budget: {e} ({groups:?})"
			)
		})?;
	}

	// Asserted after the import so a group sized as though references were free
	// reports the overrun it causes rather than the fixture shape.
	assert!(
		groups.len() > 1,
		"the fixture must split into groups the budget decides, got {groups:?}"
	);

	// The back-references have to answer on the replayed side, which is what
	// proves the reference keys the budget accounts for were actually written.
	const REFS: &str = "SELECT VALUE count(<~aa_comment) FROM ONLY zz_person:0";
	let restored = target.execute(REFS, &ses, None).await?.remove(0).result?;
	assert_eq!(restored, source.execute(REFS, &ses, None).await?.remove(0).result?);
	assert_eq!(
		restored,
		Value::Number(surrealdb_types::Number::Int(120)),
		"every referring record must be linked back"
	);
	Ok(())
}

/// The grouping follows how many ids a reference field holds, not how many
/// reference fields there are: the same row count over a longer author list must
/// be split into more statements.
#[tokio::test]
async fn grouping_follows_reference_fan_out() -> Result<()> {
	let mut sizes = Vec::new();
	for targets in [1usize, 200] {
		let ds = ds_with_batch_size(Some(1000)).await?;
		let ses = Session::owner().with_ns("test").with_db("test");
		seed_referring_records(&ds, &ses, targets, 120).await?;
		let sql = export_text(&ds, &ses).await?;
		let groups = referring_group_sizes(&sql);
		assert_eq!(
			groups.iter().sum::<usize>(),
			120,
			"every referring record must still be exported: {groups:?}"
		);
		sizes.push(*groups.iter().max().expect("the export must carry referring records"));
	}
	let (one_author, many_authors) = (sizes[0], sizes[1]);
	assert_eq!(one_author, 120, "a single-id reference must not tighten the grouping");
	assert!(
		many_authors < one_author,
		"a 200-id reference must group more tightly: {one_author} vs {many_authors}"
	);
	Ok(())
}

/// A view whose rows cannot be recomputed inside one transaction keeps them.
///
/// Recomputing a view is a single `DEFINE TABLE ... AS SELECT`, and a target
/// enforcing `transaction_max_write_keys` rejects one whose rows outgrow the
/// limit — even where the source built those same rows through writes that were
/// each well within it, one source record at a time. Nothing in the catalog
/// predicts that, so it is the case the dump cannot classify: it carries every
/// view's rows ahead of its definition, and what the rejection then costs is the
/// definition rather than the table and its data.
#[tokio::test]
async fn a_view_too_large_to_recompute_keeps_its_rows() -> Result<()> {
	let source = ds_with_batch_size(Some(10)).await?;
	let ses = Session::owner().with_ns("test").with_db("test");
	source
		.execute("DEFINE TABLE src SCHEMALESS; DEFINE TABLE v AS SELECT n FROM src;", &ses, None)
		.await?;
	// Built one record at a time, so every write the source made is one a
	// limited target would also have accepted.
	for i in 0..200 {
		source.execute(&format!("CREATE src:{i} SET n = {i}"), &ses, None).await?;
	}

	let sql = export_text(&source, &ses).await?;
	assert!(
		sql.contains("-- TABLE DATA: v"),
		"the dump must carry the view's rows, since nothing here can tell whether its \
		 definition will replay:\n{sql}"
	);

	// A limit every emitted `INSERT` fits inside, and the whole view does not.
	let target = ds_with_write_keys_limit(100).await?;
	let errors: Vec<String> = target
		.execute(&sql, &ses, None)
		.await?
		.into_iter()
		.filter_map(|r| r.result.err().map(|e| e.to_string()))
		.collect();
	assert_eq!(
		errors.len(),
		1,
		"only the view's own definition may exceed the limit — the grouping sizes every \
		 `INSERT` against it: {errors:?}"
	);
	assert!(
		errors[0].contains("maximum number of key writes"),
		"the rejection must be the write-key guard: {errors:?}"
	);

	let restored = target.execute("SELECT VALUE n FROM v ORDER BY n", &ses, None).await?;
	let restored = restored.into_iter().next().expect("one statement").result?;
	let Value::Array(rows) = &restored else {
		anyhow::bail!("`SELECT` must answer with an array, got {restored:?}");
	};
	assert_eq!(
		rows.len(),
		200,
		"the rows the definition could not recompute must survive it: {restored:?}"
	);
	Ok(())
}

/// A sequence is exported at the position it reached, not the `START` it was
/// declared with.
///
/// The definition only records where the sequence began, so emitting it verbatim
/// rewinds the allocator while the exported records keep the ids already taken
/// from it. Everything downstream of a restore depends on this one value.
#[tokio::test]
async fn sequence_exports_its_current_position() -> Result<()> {
	let ds = ds_with_batch_size(None).await?;
	let ses = Session::owner().with_ns("test").with_db("test");
	ds.execute("DEFINE SEQUENCE order_id BATCH 1 START 1", &ses, None).await?.remove(0).result?;
	for _ in 0..3 {
		ds.execute("RETURN sequence::nextval('order_id')", &ses, None).await?.remove(0).result?;
	}

	let sql = export_text(&ds, &ses).await?;
	assert!(
		sql.contains("DEFINE SEQUENCE order_id BATCH 1 START 4"),
		"the dump must carry the position the sequence reached: {sql}"
	);
	Ok(())
}

/// A sequence that has never been used exports its declared `START`.
///
/// The position is read from the per-node cursors, which do not exist yet, so
/// this pins that the declared value is what survives rather than a zero or a
/// value one past it.
#[tokio::test]
async fn unused_sequence_exports_its_declared_start() -> Result<()> {
	let ds = ds_with_batch_size(None).await?;
	let ses = Session::owner().with_ns("test").with_db("test");
	ds.execute("DEFINE SEQUENCE order_id BATCH 10 START 7", &ses, None).await?.remove(0).result?;

	let sql = export_text(&ds, &ses).await?;
	assert!(
		sql.contains("DEFINE SEQUENCE order_id BATCH 10 START 7"),
		"an unused sequence must export its declared start: {sql}"
	);
	Ok(())
}

/// The whole point of exporting the position: a restored database keeps
/// allocating past the records it was restored with.
///
/// Both ways a sequence is consumed are covered, because only one of them
/// announces itself. Feeding a record id fails loudly on a collision; feeding an
/// ordinary field produces a duplicate and no error at all, so the count of
/// distinct values is what catches it.
#[tokio::test]
async fn restored_sequence_does_not_collide_with_imported_records() -> Result<()> {
	let source = ds_with_batch_size(None).await?;
	let ses = Session::owner().with_ns("test").with_db("test");
	source
		.execute(
			"DEFINE SEQUENCE order_id BATCH 1 START 1;
			 DEFINE SEQUENCE invoice_no BATCH 1 START 1;
			 DEFINE TABLE thing SCHEMAFULL;
			 DEFINE FIELD id ON thing TYPE int DEFAULT sequence::nextval('order_id');
			 DEFINE TABLE inv SCHEMAFULL;
			 DEFINE FIELD no ON inv TYPE int DEFAULT sequence::nextval('invoice_no');",
			&ses,
			None,
		)
		.await?
		.drain(..)
		.try_for_each(|r| r.result.map(|_| ()))?;
	for _ in 0..3 {
		source
			.execute("CREATE thing CONTENT {}; CREATE inv CONTENT {};", &ses, None)
			.await?
			.drain(..)
			.try_for_each(|r| r.result.map(|_| ()))?;
	}

	let sql = export_text(&source, &ses).await?;

	let target = ds_with_batch_size(None).await?;
	target.execute(&sql, &ses, None).await?.drain(..).try_for_each(|r| r.result.map(|_| ()))?;

	// A record-id sequence: the write must be admitted at all.
	target
		.execute("CREATE thing CONTENT {}", &ses, None)
		.await?
		.remove(0)
		.result
		.map_err(|e| anyhow::anyhow!("restored record-id sequence collided: {e}"))?;

	// A plain-field sequence raises nothing on a repeat, so read the column back
	// and check the values are distinct. Three restored rows plus one new one.
	target.execute("CREATE inv CONTENT {}", &ses, None).await?.remove(0).result?;
	let nos = target
		.execute("SELECT VALUE no FROM inv", &ses, None)
		.await?
		.remove(0)
		.result?
		.into_array()
		.unwrap();
	let distinct: std::collections::BTreeSet<i64> =
		nos.iter().map(|v| v.clone().into_int().unwrap()).collect();
	assert_eq!(
		(nos.len(), distinct.len()),
		(4, 4),
		"the restored sequence must not re-issue a used value: {nos:?}"
	);
	Ok(())
}

/// A dump carries neither a table's layouts nor its migrations, and a restore
/// stamps what it reads at its own generation, so a row that has not been
/// through its table's steps has to be written as a read of it sees it: the
/// migrated value, and without the field the step removed.
#[tokio::test]
async fn a_row_behind_a_migration_step_exports_as_it_reads() -> Result<()> {
	let source = ds_with_batch_size(None).await?;
	let ses = Session::owner().with_ns("test").with_db("test");
	let mut res = source
		.execute(
			"DEFINE TABLE cfg SCHEMALESS;
			 DEFINE FIELD n ON cfg TYPE option<string>;
			 CREATE cfg:1 SET n = '5', legacy = 'x' RETURN NONE;
			 ALTER FIELD n ON cfg TYPE option<int> MIGRATE EXISTING ROWS AS n_int USING <int>$value FALLBACK 0;
			 ALTER TABLE cfg MIGRATE EXISTING ROWS AS drop_undeclared REMOVE UNDECLARED FIELDS;",
			&ses,
			None,
		)
		.await?;
	for r in res.drain(..) {
		r.result?;
	}

	const READ: &str = "SELECT * FROM cfg";
	let read = source.execute(READ, &ses, None).await?.remove(0).result?;
	assert_eq!(read, surrealdb_core::syn::value("[{ id: cfg:1, n: 5 }]")?);

	let sql = export_text(&source, &ses).await?;
	assert!(!sql.contains("legacy"), "a field the step removed must not be dumped: {sql}");
	assert!(!sql.contains("'5'"), "the dump must carry the migrated value: {sql}");

	let target = ds_with_batch_size(None).await?;
	let mut res = target.execute(&sql, &ses, None).await?;
	for r in res.drain(..) {
		r.result?;
	}
	assert_eq!(target.execute(READ, &ses, None).await?.remove(0).result?, read);
	Ok(())
}

/// A group is priced by the records it carries, and a migration step can make a
/// record write more index entries than the bytes stored for it do: a dump of
/// rows whose array a step expands has to group as tightly as rows that held
/// the long array to begin with.
#[tokio::test]
async fn grouping_follows_what_a_migration_step_makes_of_a_record() -> Result<()> {
	let ds = ds_with_batch_size(Some(1000)).await?;
	let ses = Session::owner().with_ns("test").with_db("test");
	let mut res = ds
		.execute(
			"DEFINE TABLE person SCHEMALESS;
			 DEFINE FIELD tags ON person TYPE option<array<string>>;",
			&ses,
			None,
		)
		.await?;
	for r in res.drain(..) {
		r.result?;
	}
	for i in 0..40 {
		let sql = format!("CREATE person:{i} SET tags = ['1'] RETURN NONE");
		ds.execute(&sql, &ses, None).await?.remove(0).result?;
	}
	// The rows stay as they were stored: the step is replayed on read and by the
	// rewrite job, and the index is defined over what a read of a row sees.
	let mut res = ds
		.execute(
			"ALTER FIELD tags ON person TYPE option<array<int>> MIGRATE EXISTING ROWS AS widen USING array::concat(array::map($value, |$v| <int>$v), array::range(0, 400)) FALLBACK [];
			 DEFINE INDEX ix_tags ON person FIELDS tags;",
			&ses,
			None,
		)
		.await?;
	for r in res.drain(..) {
		r.result?;
	}

	let sql = export_text(&ds, &ses).await?;
	let groups = insert_group_sizes(&sql);
	assert_eq!(groups.iter().sum::<usize>(), 40, "every record must still be exported");
	let widest = *groups.iter().max().expect("the export must carry records");
	assert!(
		widest < 40,
		"rows an array of 401 entries is read from must group more tightly than one: {groups:?}"
	);
	Ok(())
}

/// `/export` reads the whole database with the authority of root and applies no
/// table or field SELECT permission, so only a principal that bypasses record
/// permissions at the database level may use it. A roleless database-level token
/// passes the level-only `View` check the transport makes, but its reads are
/// permission checked on `/sql`; it must not receive an unfiltered dump
/// (GHSA-qh3v-rr48-x3cq). A database owner still exports.
#[tokio::test]
async fn export_refuses_a_permission_checked_principal() -> Result<()> {
	let ds = ds_with_batch_size(None).await?;

	// The advisory's vector: a roleless (RL:[]) database-level token.
	let roleless = Session {
		au: Arc::new(Auth::new(Actor::new(
			"token".to_owned(),
			vec![],
			Level::Database("test".to_owned(), "test".to_owned()),
		))),
		ns: Some("test".to_owned()),
		db: Some("test".to_owned()),
		..Session::default()
	};
	let (tx, _rx) = surrealdb_core::channel::bounded::<Vec<u8>>(16);
	let err = ds
		.export(&roleless, tx)
		.await
		.err()
		.expect("a roleless database-level token must not export");
	// The refusal must classify as not-allowed on the wire, not as a bare internal
	// error. Every transport reads this kind to pick its status (gRPC
	// PERMISSION_DENIED, HTTP 403); an unclassified refusal would instead arrive as
	// a retryable server fault. `anyhow_to_types_error` is the shared converter the
	// transports apply, so asserting its verdict covers all of them.
	let wire = surrealdb_core::err::anyhow_to_types_error(err);
	assert!(
		wire.is_not_allowed(),
		"the export refusal must classify as not-allowed, got {}",
		wire.kind_str(),
	);

	// A database owner bypasses record permissions and still exports.
	let owner =
		Session::for_level(Level::Database("test".to_owned(), "test".to_owned()), Role::Owner);
	let (tx, _rx) = surrealdb_core::channel::bounded::<Vec<u8>>(16);
	assert!(ds.export(&owner, tx).await.is_ok(), "a database owner must still be able to export",);
	Ok(())
}

/// Only a principal holding `Edit` on `Actor` in the database (`Owner` at or
/// above the database level) receives real `PASSHASH` and `PASSSCRAM` values in
/// `/export`; `Viewer` and `Editor` principals receive `[REDACTED]`.
#[tokio::test]
async fn export_redacts_user_secrets_for_non_owners() -> Result<()> {
	let ds = ds_with_batch_size(None).await?;
	let owner =
		Session::for_level(Level::Database("test".to_owned(), "test".to_owned()), Role::Owner)
			.with_ns("test")
			.with_db("test");
	ds.execute("DEFINE USER alice ON DATABASE PASSWORD 'supersecret' ROLES VIEWER;", &owner, None)
		.await?;

	let owner_sql = export_text(&ds, &owner).await?;
	assert!(
		owner_sql.contains("PASSHASH '$argon2"),
		"database owner export must preserve PASSHASH: {owner_sql}"
	);
	assert!(
		!owner_sql.contains("PASSHASH '[REDACTED]'"),
		"database owner export must not redact PASSHASH: {owner_sql}"
	);

	for role in [Role::Viewer, Role::Editor] {
		let ses = Session::for_level(Level::Database("test".to_owned(), "test".to_owned()), role)
			.with_ns("test")
			.with_db("test");
		let sql = export_text(&ds, &ses).await?;
		assert!(
			!sql.contains("PASSHASH '$argon2"),
			"{role:?} export must not disclose PASSHASH: {sql}"
		);
		assert!(
			sql.contains("PASSHASH '[REDACTED]'"),
			"{role:?} export must redact PASSHASH: {sql}"
		);
		assert!(
			sql.contains("PASSSCRAM '[REDACTED]'"),
			"{role:?} export must redact PASSSCRAM: {sql}"
		);
	}
	Ok(())
}

/// One record holding a value of every kind a record can store, each under a field
/// named for it, so a value that is lost or reshaped on the way back is reported
/// by the field that held it.
const EVERY_VALUE_KIND: &str = r#"CREATE kinds:1 SET
	tbl = type::table('s'),
	tbls = [type::table('select'), type::table('a b'), type::table('1x'), type::table('dog-1')],
	none_arr = [NONE, NULL],
	obj_none = { a: NONE, b: NULL },
	nul = NULL,
	b = true,
	i = 42,
	i_min = -9223372036854775808,
	f = 1.5,
	f_tiny = 2.2250738585072014e-308f,
	nz = -0f,
	inf = 1f / 0f,
	ninf = -1f / 0f,
	nan = 0f / 0f,
	dec = 1.25dec,
	dec_big = 1.23456789012345678901234567890dec,
	dec_zero = 0dec,
	dur = 1h2m3s4ms5us6ns,
	dur0 = 0ns,
	dt = d'2024-01-02T03:04:05.123456789Z',
	uu = u'018f0d8e-0000-7000-8000-000000000000',
	str = "quote \" and 'single' and \\ backslash\nnewline\ttab é 😀",
	str_empty = '',
	arr = [1, 'a', [2]],
	arr_empty = [],
	obj = { a: 1, 'k-d': 2, nested: { deep: [{ x: 'y' }] } },
	obj_empty = {},
	st = type::set(['a', 'b']),
	st_empty = type::set([]),
	st_rid_one = type::set([user:yard_lead]),
	st_rid_multi = type::set([user:7abc, user:yard_lead]),
	st_rid_complex = type::set([kinds:[1, { a: 2 }], `select`:1, kinds:1..5]),
	st_obj = type::set([{ a: 1 }, { a: 2 }]),
	st_nested = type::set([type::set([user:7abc]), type::set([])]),
	rng_rid = (kinds:1)..(kinds:5),
	st_rng_rid = type::set([(kinds:1)..(kinds:5)]),
	geo = (1.5, -2.5),
	geo_poly = <geometry>{ type: 'Polygon', coordinates: [[[0, 0], [1, 0], [1, 1], [0, 0]]] },
	by = type::bytes('abc'),
	by_empty = type::bytes(''),
	rid = kinds:[1, { a: 2 }],
	rid_str = kinds:`a b'c"d`,
	rid_kw = `select`:1,
	rid_range = kinds:1..5,
	rid_uuid = kinds:u'018f0d8e-0000-7000-8000-000000000000',
	rid_neg = kinds:-5,
	rid_nested = kinds:[kinds:2],
	rng1 = 1..10,
	rng2 = ..5,
	rng3 = 'a'..='z',
	rng4 = 1>..=10,
	rng5 = 1..,
	rng6 = ..,
	rx = /a\/b.*/,
	fl = type::file('bucket', '/key/with space.txt');"#;

/// Reads the record in `sql` back as its object, so a field can be compared by name.
async fn read_record_object(
	ds: &Datastore,
	ses: &Session,
	sql: &str,
) -> Result<surrealdb_types::Object> {
	match ds.execute(sql, ses, None).await?.remove(0).result? {
		Value::Object(object) => Ok(object),
		other @ Value::None
		| other @ Value::Null
		| other @ Value::Bool(_)
		| other @ Value::Number(_)
		| other @ Value::String(_)
		| other @ Value::Bytes(_)
		| other @ Value::Duration(_)
		| other @ Value::Datetime(_)
		| other @ Value::Date(_)
		| other @ Value::Time(_)
		| other @ Value::Timestamp(_)
		| other @ Value::Interval(_)
		| other @ Value::Uuid(_)
		| other @ Value::Geometry(_)
		| other @ Value::Table(_)
		| other @ Value::RecordId(_)
		| other @ Value::File(_)
		| other @ Value::Range(_)
		| other @ Value::Regex(_)
		| other @ Value::Array(_)
		| other @ Value::Set(_) => anyhow::bail!("expected the record as an object, got {other:?}"),
	}
}

/// Whether two values are the same after a round trip. Every kind compares with
/// `=` except a float, which compares by its bits so `-0` and `0` are told apart,
/// and a NaN, which equals another NaN.
fn same_round_trip_value(before: &Value, after: &Value) -> bool {
	match (before, after) {
		(
			Value::Number(surrealdb_types::Number::Float(a)),
			Value::Number(surrealdb_types::Number::Float(b)),
		) => (a.is_nan() && b.is_nan()) || a.to_bits() == b.to_bits(),
		_ => before == after,
	}
}

/// Every value kind a record stores must come back equal after an export and an
/// import, under the field that holds it: a value that is dropped, reshaped or
/// turned into a different kind is reported by name.
#[tokio::test]
async fn every_value_kind_round_trips_through_export() -> Result<()> {
	let source = ds_with_files().await?;
	let ses = Session::owner().with_ns("test").with_db("test");
	source.execute(EVERY_VALUE_KIND, &ses, None).await?.remove(0).result?;
	let sql = export_text(&source, &ses).await?;

	let target = ds_with_files().await?;
	for r in target.execute(&sql, &ses, None).await? {
		r.result?;
	}

	const READ: &str = "SELECT * FROM ONLY kinds:1";
	let before = read_record_object(&source, &ses, READ).await?;
	let after = read_record_object(&target, &ses, READ).await?;
	for (field, value) in before.iter() {
		let restored = after.get(field).cloned().unwrap_or(Value::None);
		assert!(
			same_round_trip_value(value, &restored),
			"field `{field}` changed across export and import: {value:?} became {restored:?}\n{sql}"
		);
	}
	assert_eq!(before.len(), after.len(), "a field was added or dropped\n{sql}");
	Ok(())
}

/// Runs `sql` and returns the error of its last statement, or `None` when that
/// statement succeeded.
async fn last_statement_error(
	ds: &Datastore,
	ses: &Session,
	sql: &str,
) -> Result<Option<surrealdb_types::Error>> {
	let mut res = ds.execute(sql, ses, None).await?;
	let last = res.pop().expect("the statement must produce a result");
	Ok(last.result.err())
}

/// A write whose value does not coerce to its field's TYPE is a validation error,
/// not an internal one.
#[tokio::test]
async fn a_field_coercion_failure_is_a_validation_error() -> Result<()> {
	let ds = ds_with_batch_size(None).await?;
	let ses = Session::owner().with_ns("test").with_db("test");
	ds.execute("DEFINE TABLE item SCHEMAFULL; DEFINE FIELD n ON item TYPE int;", &ses, None)
		.await?;
	let err = last_statement_error(&ds, &ses, "CREATE item:1 SET n = 'x'")
		.await?
		.expect("a string must not coerce to int");
	assert!(err.message().contains("Couldn't coerce value for field `n`"), "{err:?}");
	assert!(err.is_validation(), "a coercion failure must be a validation error: {err:?}");
	Ok(())
}

/// Sets containing record ids — singleton, multiple ids in the same table,
/// digit-leading keys, tuple/object/range/keyword keys, nested sets, sets of
/// objects, and `value::diff` patch payloads stored in untyped audit rows — must
/// export in a form that re-imports as the exact same sets rather than colliding
/// with object literal syntax (`{user:yard_lead,}` -> `{ user: NONE }`) or
/// failing to lex a digit-leading key (`{user:7abc, ...}`).
#[tokio::test]
async fn sets_of_record_ids_and_diffs_round_trip_through_export() -> Result<()> {
	let source = ds_with_batch_size(None).await?;
	let ses = Session::owner().with_ns("test").with_db("test");
	const SEED: &str = r#"
		DEFINE TABLE task SCHEMALESS;
		DEFINE FIELD assignees ON task TYPE set<record<user>>;
		CREATE task:empty SET assignees = {,};
		CREATE task:single SET assignees = [user:yard_lead];
		CREATE task:same_table SET assignees = [user:a, user:b];
		CREATE task:digit_single SET assignees = [user:7abc];
		CREATE task:digit_multi SET assignees = [user:7abc, user:yard_lead];

		DEFINE TABLE shapes SCHEMALESS;
		CREATE shapes:1 SET
			complex_ids = type::set([
				user:`123`,
				`select`:7abc,
				user:[1, 'two', user:7abc],
				user:{ team: 'yard', lead: user:yard_lead },
				user:1..10
			]),
			nested_sets = type::set([
				type::set([]),
				type::set([user:yard_lead]),
				type::set([user:7abc, user:yard_lead])
			]),
			object_sets = type::set([{ user: 'a' }, { user: 'b' }]);

		DEFINE TABLE audit SCHEMALESS;
		CREATE audit:1 SET
			before = { assignees: type::set([user:a]) },
			patch = value::diff(
				{ assignees: type::set([user:a]) },
				{ assignees: type::set([user:7abc, user:yard_lead]) }
			);
	"#;
	for r in source.execute(SEED, &ses, None).await? {
		r.result?;
	}

	let sql = export_text(&source, &ses).await?;
	let target = ds_with_batch_size(None).await?;
	for r in target.execute(&sql, &ses, None).await? {
		r.result.map_err(|e| anyhow::anyhow!("export failed to re-import: {e}\n{sql}"))?;
	}

	for query in [
		"SELECT * FROM ONLY task:empty",
		"SELECT * FROM ONLY task:single",
		"SELECT * FROM ONLY task:same_table",
		"SELECT * FROM ONLY task:digit_single",
		"SELECT * FROM ONLY task:digit_multi",
		"SELECT * FROM ONLY shapes:1",
		"SELECT * FROM ONLY audit:1",
	] {
		let before = read_record_object(&source, &ses, query).await?;
		let after = read_record_object(&target, &ses, query).await?;
		assert_eq!(after, before, "mismatch for `{query}` across export/import:\n{sql}");
	}

	let patched = target
		.execute(
			"RETURN value::patch((SELECT VALUE before FROM ONLY audit:1), (SELECT VALUE patch FROM ONLY audit:1));",
			&ses,
			None,
		)
		.await?
		.remove(0)
		.result?;
	let expected = target
		.execute("RETURN { assignees: type::set([user:7abc, user:yard_lead]) };", &ses, None)
		.await?
		.remove(0)
		.result?;
	assert_eq!(patched, expected, "re-imported value::diff patch must replay to the set:\n{sql}");
	Ok(())
}

/// Escaped field names — both reserved keywords such as `value` and identifiers
/// requiring backticks such as `` `my-value` `` — emit their parent `DEFINE FIELD`
/// before the implied `.*` element definition, emit a single `.*` definition after
/// `DEFINE FIELD OVERWRITE` re-application, and round-trip byte-identically across
/// `export -> import -> export` and `export -> import_stream -> export`.
#[tokio::test]
async fn escaped_field_wildcard_order_and_round_trip() -> Result<()> {
	let source = ds_with_batch_size(None).await?;
	let ses = Session::owner().with_ns("test").with_db("test");
	let vec768 = format!("[{}]", vec!["0.5"; 768].join(","));
	let setup = format!(
		"
		DEFINE TABLE OVERWRITE a SCHEMAFULL;
		DEFINE FIELD OVERWRITE value ON a TYPE option<array<float, 768>>;
		DEFINE TABLE OVERWRITE b SCHEMAFULL;
		DEFINE FIELD OVERWRITE value ON b TYPE array<float, 768>;
		DEFINE INDEX OVERWRITE b_v ON b FIELDS value HNSW DIMENSION 768 DIST COSINE;
		DEFINE TABLE OVERWRITE c SCHEMAFULL;
		DEFINE FIELD OVERWRITE value ON c TYPE array<float>;
		DEFINE TABLE OVERWRITE d SCHEMAFULL;
		DEFINE FIELD OVERWRITE value ON d TYPE array<float, 3>;
		DEFINE TABLE OVERWRITE e SCHEMAFULL;
		DEFINE FIELD OVERWRITE `my-value` ON e TYPE array<float, 3>;
		DEFINE TABLE OVERWRITE f SCHEMAFULL;
		DEFINE FIELD OVERWRITE v ON f TYPE array<float, 3>;
		DEFINE FIELD OVERWRITE value ON a TYPE option<array<float, 768>>;
		DEFINE FIELD OVERWRITE value ON b TYPE array<float, 768>;
		DEFINE FIELD OVERWRITE value ON c TYPE array<float>;
		DEFINE FIELD OVERWRITE value ON d TYPE array<float, 3>;
		DEFINE FIELD OVERWRITE `my-value` ON e TYPE array<float, 3>;
		DEFINE FIELD OVERWRITE v ON f TYPE array<float, 3>;
		CREATE a:1 SET value = {vec768};
		CREATE b:1 SET value = {vec768};
		CREATE c:1 SET value = [1.0, 2.0];
		CREATE d:1 SET value = [1.0, 2.0, 3.0];
		CREATE e:1 SET `my-value` = [1.0, 2.0, 3.0];
		CREATE f:1 SET v = [1.0, 2.0, 3.0];
		"
	);
	for r in source.execute(&setup, &ses, None).await? {
		r.result?;
	}

	let e1 = export_text(&source, &ses).await?;

	let target = ds_with_batch_size(None).await?;
	for r in target.import(&e1, &ses).await? {
		r.result?;
	}
	let e2 = export_text(&target, &ses).await?;
	assert_eq!(e1, e2, "export -> import -> export must be byte-identical");

	let target_stream = ds_with_batch_size(None).await?;
	let stream = futures::stream::once(async { Ok(bytes::Bytes::from(e1.clone())) });
	for r in target_stream.import_stream(&ses, stream).await? {
		r.result?;
	}
	let e3 = export_text(&target_stream, &ses).await?;
	assert_eq!(e1, e3, "export -> import_stream -> export must be byte-identical");

	for (parent, child) in [
		(
			"DEFINE FIELD OVERWRITE `value` ON a TYPE none | array<float, 768> ",
			"DEFINE FIELD OVERWRITE `value`.* ON a TYPE float ",
		),
		(
			"DEFINE FIELD OVERWRITE `value` ON b TYPE array<float, 768> ",
			"DEFINE FIELD OVERWRITE `value`.* ON b TYPE float ",
		),
		(
			"DEFINE FIELD OVERWRITE `value` ON c TYPE array<float> ",
			"DEFINE FIELD OVERWRITE `value`.* ON c TYPE float ",
		),
		(
			"DEFINE FIELD OVERWRITE `value` ON d TYPE array<float, 3> ",
			"DEFINE FIELD OVERWRITE `value`.* ON d TYPE float ",
		),
		(
			"DEFINE FIELD OVERWRITE `my-value` ON e TYPE array<float, 3> ",
			"DEFINE FIELD OVERWRITE `my-value`.* ON e TYPE float ",
		),
		(
			"DEFINE FIELD OVERWRITE v ON f TYPE array<float, 3> ",
			"DEFINE FIELD OVERWRITE v.* ON f TYPE float ",
		),
	] {
		let parent_pos = e1.find(parent).unwrap_or_else(|| panic!("missing `{parent}` in:\n{e1}"));
		let child_pos = e1.find(child).unwrap_or_else(|| panic!("missing `{child}` in:\n{e1}"));
		assert!(parent_pos < child_pos, "expected `{parent}` before `{child}` in:\n{e1}");
		assert_eq!(e1.matches(child).count(), 1, "expected a single `{child}` in:\n{e1}");
	}
	Ok(())
}
/// An export carrying 3.x `DEFINE FIELD` definitions whose `DEFAULT`, `VALUE`,
/// `COMPUTED`, and `ASSERT` clauses contain writes restores cleanly through
/// `Datastore::import`, `Datastore::execute`, and multi-chunk
/// `Datastore::import_stream`, while non-import `DEFINE FIELD` and `ALTER FIELD`
/// statements continue to be refused.
#[tokio::test]
async fn export_with_writing_field_clauses_round_trips_via_import_and_stream() -> Result<()> {
	let source = ds_with_batch_size(None).await?;
	let ses = Session::owner().with_ns("test").with_db("test");

	// Seed a database matching an upgraded 3.x catalog with writing clauses on
	// DEFAULT, VALUE, COMPUTED, and ASSERT, plus existing records.
	let seed = "OPTION IMPORT;
		DEFINE TABLE account SCHEMALESS;
		DEFINE TABLE user SCHEMALESS;
		DEFINE FIELD wallet ON user DEFAULT (CREATE ONLY account SET balance = 0).id;
		DEFINE FIELD tag ON user VALUE IF $value != NONE { $value } ELSE { (CREATE ONLY account SET balance = 1).id };
		DEFINE FIELD label ON user COMPUTED IF wallet != NONE { 'linked' } ELSE { (CREATE ONLY account SET balance = 2).id };
		DEFINE FIELD checked ON user DEFAULT true ASSERT IF $value { true } ELSE { (CREATE ONLY account SET balance = 3) != NONE };
		OPTION IMPORT = false;
		CREATE account:seed SET balance = 100;
		CREATE user:alice SET wallet = account:seed, tag = 'founder';
		CREATE user:bob SET wallet = account:seed, tag = 'member';";
	for r in source.execute(seed, &ses, None).await? {
		r.result?;
	}

	let sql = export_text(&source, &ses).await?;
	assert!(sql.contains("OPTION IMPORT;\n"), "export must carry OPTION IMPORT:\n{sql}");
	for expected in [
		"DEFINE FIELD OVERWRITE wallet ON user DEFAULT",
		"DEFINE FIELD OVERWRITE tag ON user VALUE",
		"DEFINE FIELD OVERWRITE label ON user COMPUTED",
		"DEFINE FIELD OVERWRITE checked ON user DEFAULT true ASSERT",
	] {
		assert!(sql.contains(expected), "export must carry `{expected}`:\n{sql}");
	}

	// 1. Single-batch `Datastore::import`.
	let target_import = ds_with_batch_size(None).await?;
	for r in target_import.import(&sql, &ses).await? {
		r.result?;
	}

	// 2. Single-batch `Datastore::execute`.
	let target_exec = ds_with_batch_size(None).await?;
	for r in target_exec.execute(&sql, &ses, None).await? {
		r.result?;
	}

	// 3. Multi-statement `Datastore::import_stream`, padded past the 4 KiB parser
	// chunk threshold after `OPTION IMPORT;` so subsequent `DEFINE FIELD` and
	// `INSERT` statements are parsed and planned in separate streamed steps.
	let padding = format!("-- {}\n", "x".repeat(4200));
	let streamed_sql = sql.replacen("OPTION IMPORT;\n", &format!("OPTION IMPORT;\n{padding}"), 1);
	let chunks: Vec<Result<bytes::Bytes>> =
		streamed_sql.lines().map(|line| Ok(bytes::Bytes::from(format!("{line}\n")))).collect();
	let target_stream = ds_with_batch_size(None).await?;
	for r in target_stream.import_stream(&ses, futures::stream::iter(chunks)).await? {
		r.result?;
	}

	// Verify restored data, computed fields, post-import execution, and non-import refusals
	// across all three targets.
	for (label, target) in
		[("import", &target_import), ("execute", &target_exec), ("import_stream", &target_stream)]
	{
		for query in [
			"SELECT * FROM account ORDER BY id",
			"SELECT id, wallet, tag, label, checked FROM user ORDER BY id",
		] {
			let expected = source.execute(query, &ses, None).await?.remove(0).result?;
			let actual = target.execute(query, &ses, None).await?.remove(0).result?;
			assert_eq!(actual, expected, "{label}: `{query}` differed after restore");
		}

		// Creating a new record that supplies `wallet` runs the restored VALUE, DEFAULT,
		// ASSERT, and COMPUTED clauses cleanly.
		target
			.execute("CREATE user:carol SET wallet = account:seed, tag = 'vip'", &ses, None)
			.await?
			.remove(0)
			.result?;
		let carol_label = target
			.execute("SELECT VALUE label FROM ONLY user:carol", &ses, None)
			.await?
			.remove(0)
			.result?;
		assert_eq!(carol_label, Value::String("linked".to_owned()), "{label}: computed label");

		// Reaching the write inside the restored DEFAULT clause at runtime is still blocked
		// by `NoWriteFrame`.
		let runtime_err = last_statement_error(target, &ses, "CREATE user:dave SET tag = 'new'")
			.await?
			.expect("reaching a write inside a stored DEFAULT must still fail at runtime");
		assert!(
			runtime_err.message().contains("must not have effects")
				|| runtime_err.message().contains("not allowed"),
			"{label}: unexpected runtime error: {runtime_err}"
		);

		// Interactive (non-import) DEFINE FIELD and ALTER FIELD with writes remain refused,
		// including after `OPTION IMPORT = false` turns import mode back off.
		for rejected in [
			"DEFINE FIELD OVERWRITE bad_d ON user DEFAULT (CREATE ONLY account SET balance = 0).id",
			"DEFINE FIELD OVERWRITE bad_v ON user VALUE (CREATE ONLY account SET balance = 0).id",
			"DEFINE FIELD OVERWRITE bad_c ON user COMPUTED (CREATE ONLY account SET balance = 0).id",
			"DEFINE FIELD OVERWRITE bad_a ON user ASSERT (CREATE ONLY account SET balance = 0) != NONE",
			"ALTER FIELD tag ON user VALUE (CREATE ONLY account SET balance = 0).id",
			"OPTION IMPORT; OPTION IMPORT = false; DEFINE FIELD OVERWRITE bad_off ON user DEFAULT (CREATE ONLY account SET balance = 0).id",
		] {
			let message = match target.execute(rejected, &ses, None).await {
				Err(err) => err.to_string(),
				Ok(mut res) => res
					.pop()
					.and_then(|r| r.result.err())
					.map(|err| err.message().to_owned())
					.unwrap_or_else(|| {
						panic!("{label}: `{rejected}` must be refused outside import")
					}),
			};
			assert!(
				message.contains("must not have effects") || message.contains("not allowed"),
				"{label}: unexpected refusal for `{rejected}`: {message}"
			);
		}
	}

	Ok(())
}

/// Restoring writing `DEFINE FIELD` clauses inside explicit `BEGIN ... COMMIT`
/// transactions and conditional blocks succeeds across `Datastore::import`,
/// `Datastore::execute`, and multi-chunk `Datastore::import_stream`, while
/// non-import and `OPTION IMPORT = false` transactions continue to refuse them.
#[tokio::test]
async fn import_admits_writing_field_clauses_inside_transactions_and_blocks() -> Result<()> {
	let ses = Session::owner().with_ns("test").with_db("test");
	let padding = format!("-- {}\n", "x".repeat(4200));
	let script = format!(
		"OPTION IMPORT;\n{padding}\
		BEGIN;\n\
		DEFINE TABLE account SCHEMALESS;\n\
		DEFINE TABLE user SCHEMALESS;\n\
		DEFINE FIELD wallet ON user DEFAULT (CREATE ONLY account SET balance = 0).id;\n\
		IF true {{\n\
			DEFINE FIELD tag ON user VALUE IF $value != NONE {{ $value }} ELSE {{ (CREATE ONLY account SET balance = 1).id }};\n\
		}};\n\
		INSERT INTO account [{{ id: account:seed, balance: 100 }}];\n\
		INSERT INTO user [{{ id: user:alice, wallet: account:seed, tag: 'founder' }}];\n\
		COMMIT;\n"
	);

	let target_import = ds_with_batch_size(None).await?;
	for r in target_import.import(&script, &ses).await? {
		r.result?;
	}

	let target_exec = ds_with_batch_size(None).await?;
	for r in target_exec.execute(&script, &ses, None).await? {
		r.result?;
	}

	let chunks: Vec<Result<bytes::Bytes>> =
		script.lines().map(|line| Ok(bytes::Bytes::from(format!("{line}\n")))).collect();
	let target_stream = ds_with_batch_size(None).await?;
	for r in target_stream.import_stream(&ses, futures::stream::iter(chunks)).await? {
		r.result?;
	}

	for (label, target) in
		[("import", &target_import), ("execute", &target_exec), ("import_stream", &target_stream)]
	{
		let wallet = target
			.execute("SELECT VALUE wallet FROM ONLY user:alice", &ses, None)
			.await?
			.remove(0)
			.result?;
		assert_eq!(
			wallet,
			Value::RecordId(surrealdb_types::RecordId::new("account", "seed")),
			"{label}: restored user:alice.wallet"
		);

		for rejected in [
			"BEGIN; DEFINE FIELD OVERWRITE bad_tx ON user DEFAULT (CREATE ONLY account SET balance = 0).id; COMMIT;",
			"OPTION IMPORT; OPTION IMPORT = false; BEGIN; DEFINE FIELD OVERWRITE bad_tx2 ON user DEFAULT (CREATE ONLY account SET balance = 0).id; COMMIT;",
			"OPTION IMPORT; BEGIN; OPTION IMPORT = false; DEFINE FIELD OVERWRITE bad_tx3 ON user DEFAULT (CREATE ONLY account SET balance = 0).id; COMMIT;",
		] {
			let messages: Vec<String> = match target.execute(rejected, &ses, None).await {
				Err(err) => vec![err.to_string()],
				Ok(res) => res
					.into_iter()
					.filter_map(|r| r.result.err().map(|e| e.message().to_owned()))
					.collect(),
			};
			assert!(
				messages
					.iter()
					.any(|m| m.contains("must not have effects") || m.contains("not allowed")),
				"{label}: unexpected refusal for `{rejected}`: {messages:?}"
			);
		}
	}
	Ok(())
}

/// A bucket defined with credentials inside its `BACKEND` URL must not hand them
/// back through `INFO FOR DB`, `INFO FOR DB STRUCTURE` or an export, while the
/// rest of the URL stays visible. Each `DEFINE BUCKET` below must still be
/// accepted, because connecting uses the URL as it was written; the credential
/// parameters are spelled in the query form, in the userinfo form, and with
/// percent-encoded parameter names, and with tab or newline characters inside a
/// name or inside the user and password part, which the URL parser decodes or
/// ignores before it uses them.
#[tokio::test]
async fn bucket_backend_credentials_are_redacted_in_info_and_export() -> Result<()> {
	let ds = Datastore::builder()
		.with_capabilities(Capabilities::all().with_experimental(Targets::All))
		.build_with_path("memory")
		.await?;
	new_ns_db(&ds, "test", "test").await?;
	let ses = Session::owner().with_ns("test").with_db("test");

	// Every secret below must be absent from every rendering.
	let secrets = [
		"AKIAQUERYKEY1",
		"QUERYSECRET1",
		"USERINFOSECRET2",
		"AKIAENCODED3",
		"ENCODEDSECRET3",
		"AZSASSECRET4",
		"CTLSECRET5",
		"CTLACCESS5",
		"TABSECRET6",
	];
	// The parts of each URL that are not secret must still be shown.
	let visible = [
		"query-bkt",
		"region=us-east-1",
		"prefix=data",
		"minio.example.com:9000",
		"userinfo-bkt",
		"region=eu-west-1",
		"encoded-bkt",
		"region=us-west-2",
		"myaccount",
		"mycontainer",
		"prefix=logs",
		"control-bkt",
		"region=ap-south-1",
		"tabbed-bkt",
		"region=eu-north-1",
		"[REDACTED]",
	];

	let define = r#"
		DEFINE BUCKET query BACKEND "s3:/query-bkt?region=us-east-1&prefix=data&access_key=AKIAQUERYKEY1&secret_key=QUERYSECRET1";
		DEFINE BUCKET userinfo BACKEND "s3://AKIAUSERINFO2:USERINFOSECRET2@minio.example.com:9000/userinfo-bkt?region=eu-west-1";
		DEFINE BUCKET encoded BACKEND "s3:/encoded-bkt?region=us-west-2&access%5Fkey=AKIAENCODED3&s%65cret_%6bey=ENCODEDSECRET3";
		DEFINE BUCKET azure BACKEND "azure://myaccount/mycontainer?prefix=logs&sas_token=sv%3D2022-11-02%26sig%3DAZSASSECRET4";
		DEFINE BUCKET control BACKEND "s3:/control-bkt?region=ap-south-1&access_k\tey=CTLACCESS5&sec\nret_ke\ty=CTLSECRET5";
		DEFINE BUCKET tabbed BACKEND "s3:/\t/AKIATABBED6:TABSECRET6@minio.example.com/tabbed-bkt?region=eu-north-1";
		DEFINE BUCKET plain BACKEND "memory";
	"#;
	for (i, res) in ds.execute(define, &ses, None).await?.into_iter().enumerate() {
		res.result.map_err(|e| anyhow::anyhow!("DEFINE BUCKET statement {i} was refused: {e}"))?;
	}

	let info = ds.execute("INFO FOR DB", &ses, None).await?.remove(0).result?;
	let info = surrealdb_types::ToSql::to_sql(&info);
	let structure = ds.execute("INFO FOR DB STRUCTURE", &ses, None).await?.remove(0).result?;
	let structure = surrealdb_types::ToSql::to_sql(&structure);
	let export = export_text(&ds, &ses).await?;

	for (what, text) in
		[("INFO FOR DB", &info), ("INFO FOR DB STRUCTURE", &structure), ("export", &export)]
	{
		for secret in secrets {
			assert!(!text.contains(secret), "{what} discloses `{secret}`: {text}");
		}
		for part in visible {
			assert!(text.contains(part), "{what} lost the non-secret `{part}`: {text}");
		}
		assert!(text.contains("memory"), "{what} lost the memory bucket: {text}");
	}
	// The encoded parameter names keep the spelling they were written with.
	for (what, text) in
		[("INFO FOR DB", &info), ("INFO FOR DB STRUCTURE", &structure), ("export", &export)]
	{
		assert!(
			text.contains("s%65cret_%6bey=[REDACTED]"),
			"{what} must redact the percent-encoded secret_key: {text}"
		);
	}
	Ok(())
}
