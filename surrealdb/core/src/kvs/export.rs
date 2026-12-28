use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::num::NonZeroU64;
use std::sync::Arc;

use anyhow::Result;
use async_channel::Sender;
use common::fmt::EscapeIdent;
use surrealdb_rpc::export::Config;
use surrealdb_types::ToSql;

use super::Transaction;
use crate::catalog::providers::{
	ApiProvider, AuthorisationProvider, BucketProvider, DatabaseProvider, NamespaceProvider,
	TableProvider, TypeProvider, UserProvider,
};
use crate::catalog::{
	DatabaseId, Error, NamespaceId, Record, TableDefinition, TableType, ViewDefinition,
};
use crate::exec::ExecutionContext;
use crate::exec::analyzer_function::StreamingAnalyzerFunction;
use crate::exec::permission::{PhysicalIndexEntry, index_entry_physical};
use crate::exec::planner::Planner;
use crate::expr::access::AccessDuration;
use crate::expr::access_type::{
	AccessType, BearerAccess, BearerAccessSubject, BearerAccessType, JwtAccess, JwtAccessIssue,
	JwtAccessVerify, JwtAccessVerifyJwks, JwtAccessVerifyKey, RecordAccess,
};
use crate::expr::paths::{IN, OUT};
use crate::expr::statements::OptionStatement;
use crate::expr::statements::define::{
	DefineAccessStatement, DefineDatabaseStatement, DefineKind, DefineKind as SqlDefineKind,
	DefineUserStatement,
};
use crate::expr::user::UserDuration;
use crate::expr::{
	Algorithm, Base, DefineAnalyzerStatement, Expr, Expr as SqlExpr, Idiom, Idiom as SqlIdiom,
	Literal, Literal as SqlLiteral, Param, Part,
};
use crate::idx::ft::fulltext::FullTextIndex;
use crate::idx::index::IndexOperation;
use crate::idx::spatial::CoverConfig;
use crate::key::schema::{RecordKey, RecordPrefix};
use crate::key::{KVKeyDecode, KVSubspace};
use crate::kvs::LayoutSet;
use crate::kvs::sequences::next_unissued_value;
use crate::val::TableName;
use crate::{catalog, val};

struct InlineCommentWriter<'a, F>(&'a mut F);
impl<F: fmt::Write> fmt::Write for InlineCommentWriter<'_, F> {
	fn write_str(&mut self, s: &str) -> fmt::Result {
		for c in s.chars() {
			self.write_char(c)?
		}
		Ok(())
	}

	fn write_char(&mut self, c: char) -> fmt::Result {
		match c {
			'\n' => self.0.write_str("\\n"),
			'\r' => self.0.write_str("\\r"),
			// NEL/Next Line
			'\u{0085}' => self.0.write_str("\\u{0085}"),
			// line separator
			'\u{2028}' => self.0.write_str("\\u{2028}"),
			// Paragraph separator
			'\u{2029}' => self.0.write_str("\\u{2029}"),
			_ => self.0.write_char(c),
		}
	}
}

struct InlineCommentDisplay<F>(F);
impl<F: fmt::Display> fmt::Display for InlineCommentDisplay<F> {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		fmt::Write::write_fmt(&mut InlineCommentWriter(f), format_args!("{}", self.0))
	}
}

/// Renders a config definition as `DEFINE CONFIG OVERWRITE …`, for idempotent
/// re-import into a target database that may already hold a config of that kind.
///
/// [`catalog::ConfigDefinition`]'s own `ToSql` emits `DEFINE CONFIG …` without
/// `OVERWRITE`, so this writes the `OVERWRITE` header and delegates to
/// [`catalog::ConfigDefinition::fmt_clause_sql`] for the clause body.
struct DefineConfig<'a>(&'a catalog::ConfigDefinition);

impl ToSql for DefineConfig<'_> {
	fn fmt_sql(&self, f: &mut String, fmt: surrealdb_types::SqlFormat) {
		f.push_str("DEFINE CONFIG OVERWRITE ");
		self.0.fmt_clause_sql(f, fmt);
	}
}

/// Renders a `DEFINE USER` statement for export, preserving or redacting
/// password hashes and SCRAM verifiers according to the exporting principal's
/// privileges on `Actor` in the database.
struct ExportUser {
	stmt: DefineUserStatement,
	include_secrets: bool,
}

impl ToSql for ExportUser {
	fn fmt_sql(&self, f: &mut String, fmt: surrealdb_types::SqlFormat) {
		if self.include_secrets {
			self.stmt.fmt_sql(f, fmt);
		} else {
			self.stmt.fmt_redacted_sql(f, fmt);
		}
	}
}

/// What an export reads a table's rows in: the context a row is brought
/// through its table's pending migration steps in, the options it runs with,
/// and the datastore's configured write-cardinality guard (`None` when
/// disabled). `ctx` carries the transaction the export reads in.
pub(crate) struct RowFrame {
	pub(crate) ctx: crate::ctx::FrozenContext,
	pub(crate) opt: crate::dbs::Options,
	pub(crate) include_user_secrets: bool,
	pub(crate) max_write_keys: Option<NonZeroU64>,
}

/// Writes the full database contents as binary SQL.
///
/// A record is written as a read of it sees it: a row stamped before a
/// migration step of its table is brought through the steps it has not passed,
/// because a dump carries neither the layouts nor the migrations and a restore
/// stamps what it reads at its own generation.
///
/// Runs as a job a transport has already begun streaming, so a failure raised in
/// here cannot change the status the caller was given. `Datastore::export_with_config`
/// rejects a config this cannot honour — `versions`, which a dump has no grammar
/// for — before handing the job over, and that is where a new such rejection goes.
pub(crate) async fn export(
	tx: &Transaction,
	frame: RowFrame,
	ns: &str,
	db: &str,
	cfg: Config,
	batch_size: u32,
	chn: Sender<Vec<u8>>,
) -> Result<()> {
	let db = tx.get_db_by_name(ns, db, None).await?.ok_or_else(|| {
		anyhow::Error::new(Error::DbNotFound {
			name: db.to_owned(),
		})
	})?;
	let include_user_secrets = frame.include_user_secrets;
	let max_write_keys = frame.max_write_keys;
	let exec = ExecutionContext::privileged_database(
		frame.ctx,
		frame.opt,
		tx.expect_ns_by_name(ns).await?,
		Arc::clone(&db),
	);

	// Output OPTIONS, DATABASE, USERS, ACCESSES, PARAMS, FUNCTIONS, ANALYZERS
	export_metadata(tx, &cfg, &chn, &db, include_user_secrets).await?;
	// Output TABLES
	export_tables(
		tx,
		&exec,
		&cfg,
		&chn,
		db.namespace_id,
		db.database_id,
		batch_size,
		max_write_keys,
	)
	.await?;
	Ok(())
}

/// The `DEFINE DATABASE` line carrying the clauses held by the database itself,
/// or `None` for a database that holds none of them.
///
/// A database's compatibility level is one of its clauses: a level other than
/// [`catalog::DatabaseCompatibility::LEVEL_4`], the level a store at the
/// current feature level gives a new database, is carried like any other, and
/// the line names the level whenever it is emitted. A database at level 4
/// restored without the line takes the level the target store gives a new
/// database.
///
/// Emitted only when there is a clause to carry, because `DEFINE DATABASE` is
/// authorized at `Edit` on `Database` in the namespace: a dump holding the line
/// can only be restored by a namespace-level principal — a database-level
/// `OWNER` is refused it — where one without it restores under database-level
/// rights. Gating on the clauses confines that floor to the dumps that would
/// otherwise lose one.
///
/// The cost of the gate is that a clause is cleared on the target only by a dump
/// that carries some other clause. Restoring a database that holds none of them
/// over a target that holds one leaves the target's in place, so the two differ
/// in a clause the source does not have. Emitting the line unconditionally would
/// settle that and put every restore behind namespace-level rights, including
/// the one this exists for: a database-level principal restoring their own
/// database.
///
/// The name is the session's own database rather than the exported name, because
/// a restore must not write outside its target: `DEFINE DATABASE` does not
/// switch the session, so a literal name would reconfigure whichever database
/// bears that name in the target namespace instead of the one being restored
/// into. `$session.db` is a context value rather than a function call, so it
/// resolves whatever the capability policy allows, a `DEFINE PARAM` in the
/// dump's own parameters section cannot shadow it, and the name reaches the
/// statement as a value, needing no escaping.
fn define_database_statement_from_definition(
	def: &catalog::DatabaseDefinition,
) -> Option<DefineDatabaseStatement> {
	if def.comment.is_none()
		&& def.changefeed.is_none()
		&& !def.strict
		&& *def.compatibility == catalog::DatabaseCompatibility::LEVEL_4
	{
		return None;
	}
	Some(DefineDatabaseStatement {
		kind: SqlDefineKind::Overwrite,
		id: None,
		name: SqlExpr::Idiom(SqlIdiom(vec![
			Part::Start(SqlExpr::Param(Param::from("session".to_owned()))),
			Part::Field("db".into()),
		])),
		strict: def.strict,
		comment: def
			.comment
			.clone()
			.map(|v| SqlExpr::Literal(SqlLiteral::String(v.into())))
			.unwrap_or(SqlExpr::Literal(SqlLiteral::None)),
		changefeed: def.changefeed,
		compatibility: Some(def.compatibility.get()),
	})
}

async fn export_metadata(
	tx: &Transaction,
	cfg: &Config,
	chn: &Sender<Vec<u8>>,
	def: &catalog::DatabaseDefinition,
	include_user_secrets: bool,
) -> Result<()> {
	let (ns, db) = (def.namespace_id, def.database_id);

	// Output OPTIONS
	export_section("OPTION", [OptionStatement::import()].into_iter(), chn).await?;

	// Output DATABASE
	//
	// Gated like every other section: the statement rewrites the target
	// database's own clauses, so an export that was asked for a few tables must
	// not carry it.
	if cfg.database_definition
		&& let Some(stmt) = define_database_statement_from_definition(def)
	{
		export_section("DATABASE", std::iter::once(stmt), chn).await?;
	}

	// Output USERS
	if cfg.users {
		let users = tx.all_db_users(ns, db, None).await?;
		export_section(
			"USERS",
			users.iter().map(|x| ExportUser {
				stmt: define_user_statement_from_definition(Base::Db, x),
				include_secrets: include_user_secrets,
			}),
			chn,
		)
		.await?;
	}

	// Output TYPES
	//
	// Every other definition the export holds may name a type, in a kind, a cast or a
	// permission, and is checked against the catalog when it is defined, so the types are
	// defined first, each after the types it names; an export that holds none of them has no use
	// for one.
	if cfg.tables.is_any()
		|| cfg.functions
		|| cfg.accesses
		|| cfg.params
		|| cfg.apis
		|| cfg.buckets
		|| cfg.modules
		|| cfg.configs
	{
		let types = tx.all_db_types(ns, db, None).await?;
		export_section("TYPES", in_dependency_order(&types).into_iter(), chn).await?;
	}

	// Output ACCESSES
	if cfg.accesses {
		let accesses = tx.all_db_accesses(ns, db, None).await?;
		export_section(
			"ACCESSES",
			accesses.iter().map(|x| define_access_statement_from_definition(Base::Db, x).redact()),
			chn,
		)
		.await?;
	}

	// Output PARAMS
	if cfg.params {
		let params = tx.all_db_params(ns, db, None).await?;
		export_section("PARAMS", params.iter(), chn).await?;
	}

	// Output FUNCTIONS
	if cfg.functions {
		let functions = tx.all_db_functions(ns, db, None).await?;
		export_section("FUNCTIONS", functions.iter(), chn).await?;
	}

	// Output ANALYZERS
	if cfg.analyzers {
		let analyzers = tx.all_db_analyzers(ns, db, None).await?;
		export_section(
			"ANALYZERS",
			analyzers.iter().map(define_analyzer_statement_from_definition),
			chn,
		)
		.await?;
	}

	// Output APIS
	if cfg.apis {
		let apis = tx.all_db_apis(ns, db, None).await?;
		export_section("APIS", apis.iter(), chn).await?;
	}

	// Output BUCKETS
	if cfg.buckets {
		let buckets = tx.all_buckets(crate::catalog::BucketLevel::Db(ns, db), None).await?;
		export_section("BUCKETS", buckets.iter(), chn).await?;
	}

	// Output EXTENSIONS
	if cfg.modules {
		let modules = tx.all_db_modules(ns, db, None).await?;
		export_section("EXTENSIONS", modules.iter(), chn).await?;
	}

	// Output CONFIGS
	if cfg.configs {
		let configs = tx.all_db_configs(ns, db, None).await?;
		export_section("CONFIGS", configs.iter().map(DefineConfig), chn).await?;
	}

	// Output SEQUENCES
	//
	// A definition carries the `START` the sequence was declared with, which is
	// only where it began. Emitting that verbatim would rewind the sequence on
	// import while the exported records keep the ids already allocated from it,
	// so the first `sequence::nextval` after a restore would re-issue a value
	// that is in use. Each sequence is therefore exported at the position it
	// reached, which is what an import has to re-establish.
	if cfg.sequences {
		let sequences = tx.all_db_sequences(ns, db, None).await?;
		let mut positioned = Vec::with_capacity(sequences.len());
		for sq in sequences.iter() {
			let mut sq = sq.clone();
			sq.start = next_unissued_value(tx, ns, db, sq.name.as_str(), sq.start, None).await?;
			positioned.push(sq);
		}
		export_section("SEQUENCES", positioned.iter(), chn).await?;
	}

	Ok(())
}

async fn export_section<T>(
	title: &str,
	items: impl ExactSizeIterator<Item = T>,
	chn: &Sender<Vec<u8>>,
) -> Result<()>
where
	T: ToSql,
{
	if items.len() == 0 {
		return Ok(());
	}

	chn.send(bytes!("-- ------------------------------")).await?;
	chn.send(bytes!(format!("-- {}", InlineCommentDisplay(title)))).await?;
	chn.send(bytes!("-- ------------------------------")).await?;
	chn.send(bytes!("")).await?;

	for item in items {
		chn.send(bytes!(format!("{};", item.to_sql()))).await?;
	}

	chn.send(bytes!("")).await?;
	Ok(())
}

#[expect(clippy::too_many_arguments)]
async fn export_tables(
	tx: &Transaction,
	exec: &ExecutionContext,
	cfg: &Config,
	chn: &Sender<Vec<u8>>,
	ns: NamespaceId,
	db: DatabaseId,
	batch_size: u32,
	max_write_keys: Option<NonZeroU64>,
) -> Result<()> {
	// Check if tables are included in the export config
	if !cfg.tables.is_any() {
		return Ok(());
	}
	// Fetch all of the tables for this NS / DB
	let tables = tx.all_tb(ns, db, None).await?;
	// Warn if any specified table names don't match existing tables
	if let Some(names) = cfg.tables.names() {
		let existing: Vec<&str> = tables.iter().map(|t| t.name.as_str()).collect();
		for name in names {
			if !existing.contains(&name.as_str()) {
				warn!("Table '{name}' does not exist in the database");
			}
		}
	}
	// Split the tables the export config selects into the ones holding records
	// of their own and the views derived from them.
	let (views, stored): (Vec<&TableDefinition>, Vec<&TableDefinition>) = tables
		.iter()
		.filter(|t| cfg.tables.includes(t.name.as_str()))
		.partition(|t| t.view.is_some());
	// The table names this dump goes on to define. A view reading a name that is
	// not among them restores against whatever the target already holds under
	// it, and fails outright when the target holds nothing.
	let emitted: HashSet<&str> =
		stored.iter().chain(views.iter()).map(|t| t.name.as_str()).collect();
	// The stored tables the emitted views recompute from.
	//
	// A view's `DEFINE TABLE ... AS SELECT` clears its table's whole key range
	// before recomputing, and that range holds more than the view's own rows: a
	// `REFERENCE` field naming the view writes its backlink there, and a graph
	// edge with one end in the view writes that end there. Both are written by
	// another table's records, and clearing them is silent — the definition
	// succeeded, and what it cleared was never its own.
	//
	// So a stored table is emitted before the view definitions when a definition
	// reads it, and after them when none does. What no order settles is a table
	// that is both: one a view reads and one holding a reference or an edge into
	// a view. Its records have to come first, and the link they write is
	// cleared.
	//
	// First is not a preference there. An import runs no view maintenance —
	// `process_table_views` returns early under `OPTION IMPORT` — so a
	// definition placed ahead of its source's records recomputes over an empty
	// table, and no record written afterwards ever fills it. The rows a view
	// restores with are the ones its definition recomputes at the moment it
	// runs, or the ones this dump carried under the plain table when it does
	// not run at all.
	//
	// A definition reads more than the tables it selects from: a subquery in its
	// clauses reads the tables it names, and the definition fails when one is
	// undefined ([`tables_read`]).
	let reads: HashMap<&str, Vec<TableName>> =
		views.iter().map(|table| (table.name.as_str(), tables_read(table))).collect();
	let view_sources: HashSet<&str> = reads.values().flatten().map(|name| name.as_str()).collect();
	let (read_by_a_view, unread): (Vec<&TableDefinition>, Vec<&TableDefinition>) =
		stored.into_iter().partition(|table| view_sources.contains(table.name.as_str()));
	// Emit the tables the views read first, structure then data, in name order.
	for table in &read_by_a_view {
		export_table_structure(tx, ns, db, table, chn).await?;
		if cfg.records {
			export_table_data(tx, exec, ns, db, table, chn, batch_size, max_write_keys).await?;
		}
	}
	// A view is derived state: replaying its `DEFINE TABLE` recomputes it from
	// the tables it reads, and fails outright when one of them is absent. So a
	// view's definition follows every table it reads, and a view this dump can
	// replay carries no records — the definition writes those rows itself, and
	// an `INSERT` carrying the same ids is refused as a duplicate record. The
	// read-only rule on view tables does not stand in the way of that `INSERT`:
	// a restore runs under `OPTION IMPORT`, which exempts it, so the statement
	// reaches the record and fails on the id.
	//
	// Recomputation reproduces the exported rows exactly when the projection is
	// a function of its source rows, and not when it reads anything else —
	// `time::now()`, `rand()`, a value from outside the database. Those rows
	// come back recomputed, and that is the trade this makes rather than an
	// oversight: what the restore holds is the view, recomputed.
	for (table, deferral) in order_views(&views, &reads) {
		// A reason the definition is already known not to replay is reported, in
		// the log and in the dump alike — the log belongs to the server, and an
		// operator running `surreal export` reads the file.
		let read = reads.get(table.name.as_str()).map_or(&[][..], Vec::as_slice);
		if let Some(reason) = unreplayable_view(table, read, &emitted, deferral) {
			warn!("{reason}");
			chn.send(bytes!("-- ------------------------------")).await?;
			chn.send(bytes!(format!("-- NOTE: {}.", InlineCommentDisplay(&reason)))).await?;
			chn.send(bytes!("-- ------------------------------")).await?;
			chn.send(bytes!("")).await?;
		}
		// Every view is emitted as the same table without its `AS SELECT`, then
		// its records, then the definition, whether or not anything here can see
		// a reason the definition will not replay.
		//
		// The three statements settle every outcome between them: a definition
		// that replays begins by clearing the table, so its recomputed rows
		// replace these and nothing collides, and one that fails takes its own
		// writes back with it, leaving the plain table and these rows behind
		// under that name.
		//
		// It is unconditional because whether the definition replays is not a
		// property of the database being exported. Some reasons it will not are
		// visible here — an analysis that no longer accepts the clauses, a
		// definition cycle, a source this dump does not carry — but others
		// belong to the target alone: recomputing a view is one transaction, so
		// a target enforcing `transaction_max_write_keys` rejects a view whose
		// rows outgrow the limit, even where the source built those same rows
		// through writes that were each within it. An export that carried the
		// rows only for the reasons it can name would still lose a view to the
		// ones it cannot.
		//
		// The plain table goes first whether or not a row follows, because it is
		// what makes the name exist at all. A dump that leaves the name to an
		// `INSERT` loses an empty view outright — and with it every view reading
		// that name, whose own definition then finds nothing there.
		//
		// It keeps the view's name and nothing that would refuse the view's
		// rows, because maintaining a view runs the table's triggers and
		// nothing else: its stored rows never met the table's own rules, and
		// writing them back through an ordinary `INSERT` is the first time
		// anything asks them to.
		//
		// - `SCHEMAFULL` goes, and the fields are left to the structure after the records: a row
		//   can carry a field the view does not define, hold a value its declared type rejects,
		//   ignore a `VALUE` clause and fail its `ASSERT`. A `REFERENCE` among those definitions
		//   would also write a backlink under the table it points at, which the exported database
		//   never had and no `DEFINE TABLE ... AS SELECT` clears.
		// - `DROP` goes, or the table discards every record written to it and reports nothing — the
		//   one loss here that leaves no trace for the import to report.
		// - The type becomes `ANY`, because a relation table rejects what a plain `INSERT` writes
		//   it, `in` and `out` or not. `ANY` stores those two as the fields they were and writes no
		//   edge, which is what maintaining the view did.
		//
		// So a fallback restore is left holding a plain, permissive table
		// carrying the view's rows and its field definitions. A definition that
		// replays supersedes all of it: it states the table's own mode, type
		// and `DROP`, and recomputes the rows under them.
		let fallback = TableDefinition {
			view: None,
			schemafull: false,
			drop: false,
			table_type: TableType::Any,
			..table.clone()
		};
		chn.send(bytes!(format!("{};", fallback.to_sql()))).await?;
		chn.send(bytes!("")).await?;
		// KNOWN GAP: a view whose source this dump leaves out can still lose
		// its carried rows on restore, silently.
		//
		// `DEFINE TABLE ... AS SELECT` clears the table before recomputing. The
		// reasoning above covers a target holding *nothing* under the source's
		// name, where the statement fails and takes its own writes back. It
		// does not cover a target holding something *else* under that name: the
		// statement then succeeds, deletes the rows this dump wrote and
		// replaces them with a recomputation over data this database never had,
		// while the NOTE above called the outcome merely open.
		//
		// Emitting the definition before the records for the flagged cases
		// makes that loud instead of silent, but it also makes the legitimate
		// restore loud: against a target that holds the *right* source, the
		// recomputation lands first and the records that follow collide with
		// it, so a correct restore reports a failed statement and answers 422.
		// Measured, not assumed — `a_restore_with_the_source_recomputes_over_the_rows`
		// fails that way under the reordering.
		//
		// The two cases are indistinguishable from here: an export cannot tell
		// a target's right source from a same-named wrong one. Which failure to
		// have is a product decision rather than an exporter's, so the order
		// is unchanged until it is made.
		if cfg.records {
			export_table_data(tx, exec, ns, db, table, chn, batch_size, max_write_keys).await?;
		}
		export_table_structure(tx, ns, db, table, chn).await?;
	}
	// The stored tables no view reads, structure and data together, in name
	// order — after every view definition, so a reference or an edge into a view
	// is written into a range nothing clears again.
	//
	// The structure goes here with the records rather than ahead of the views,
	// because a definition that reaches a table through a name its text does not
	// hold — a computed table name, a record link, a function body — is one
	// nothing here can order: it finds the name undefined and fails, and the rows
	// this dump carried stay under the plain table it fell back to. A dump that
	// defined every name up front would let that definition succeed against an
	// empty table and recompute the rows away instead.
	for table in &unread {
		export_table_structure(tx, ns, db, table, chn).await?;
		if cfg.records {
			export_table_data(tx, exec, ns, db, table, chn, batch_size, max_write_keys).await?;
		}
	}

	Ok(())
}

/// The tables replaying `table`'s view definition reads: the ones it selects
/// from, then the ones its clauses name — the `FROM` of a subquery, a record id,
/// a graph hop — other than the view's own.
///
/// A table a clause reaches only through a name its text does not hold — a
/// computed table name, a record link, a function body — is not among them, and
/// no order of the dump can place the definition after it.
fn tables_read(table: &TableDefinition) -> Vec<TableName> {
	let Some(view) = &table.view else {
		return Vec::new();
	};
	let mut read = view.source_tables().to_vec();
	for name in view.clause_tables() {
		if name != table.name && !read.contains(&name) {
			read.push(name);
		}
	}
	read
}

/// Why replaying this view's `DEFINE TABLE` may not put its rows back, or
/// `None` when the dump can replay it.
///
/// Three things stop a replay. [`ViewDefinition::Select`] is the classification
/// a stored view degrades to when the aggregation analysis rejects its clauses:
/// no write to a source updates such a view, and the same analysis rejects the
/// `DEFINE TABLE` that would recreate it, so its stored rows are state nothing
/// can recompute. A definition cycle is the second: the catalog stores one, and
/// whichever member an order emits first reads a name the dump has not defined
/// yet. A table in `read`, the tables the definition reads, that this dump does
/// not define is the third: the definition reads whatever the target holds under
/// that name, and raises `TbNotFound` when the target holds nothing.
///
/// Only the first two are settled here. The third depends on the target, so what
/// this reports is that the outcome is open, not that the replay will fail.
fn unreplayable_view(
	table: &TableDefinition,
	read: &[TableName],
	emitted: &HashSet<&str>,
	deferral: Deferral,
) -> Option<String> {
	let view = table.view.as_ref()?;
	if matches!(view, ViewDefinition::Select { .. }) {
		return Some(format!(
			"Table '{}' is a view this version can no longer maintain, so its definition cannot \
			 be replayed",
			InlineCommentDisplay(&table.name)
		));
	}
	match deferral {
		Deferral::Cycle => {
			return Some(format!(
				"Table '{}' is a view in a definition cycle, which no order of this dump can \
				 replay",
				InlineCommentDisplay(&table.name)
			));
		}
		Deferral::BehindCycle => {
			return Some(format!(
				"Table '{}' is a view reading a definition cycle, so this dump defines a table it \
				 reads after it",
				InlineCommentDisplay(&table.name)
			));
		}
		Deferral::None => {}
	}
	let missing: Vec<String> = read
		.iter()
		.filter(|t| !emitted.contains(t.as_str()))
		.map(|t| format!("'{}'", InlineCommentDisplay(t)))
		.collect();
	if missing.is_empty() {
		return None;
	}
	Some(format!(
		"Table '{}' is a view over {}, which this export does not carry",
		InlineCommentDisplay(&table.name),
		missing.join(", ")
	))
}

/// Orders views so each one follows the views it reads, as `reads` holds them by
/// view name ([`tables_read`]), pairing each with whether it is one this order
/// cannot satisfy.
fn order_views<'a>(
	views: &[&'a TableDefinition],
	reads: &HashMap<&str, Vec<TableName>>,
) -> Vec<(&'a TableDefinition, Deferral)> {
	let graph: Vec<(&str, &[TableName])> = views
		.iter()
		.map(|t| (t.name.as_str(), reads.get(t.name.as_str()).map_or(&[][..], Vec::as_slice)))
		.collect();
	let order = view_order(&graph);
	order
		.order
		.iter()
		.map(|&i| {
			let deferral = if order.cyclic.contains(&i) {
				Deferral::Cycle
			} else if order.behind_cycle.contains(&i) {
				Deferral::BehindCycle
			} else {
				Deferral::None
			};
			(views[i], deferral)
		})
		.collect()
}

/// Whether the emission order put a view after every table it reads, and if not,
/// why it could not.
///
/// The two failures are distinguished because they say different things about
/// the schema: a cycle is a property of the definitions themselves, whereas a
/// view behind one is ordinary and unreplayable only by association.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Deferral {
	/// Emitted after every table it reads.
	None,
	/// On a definition cycle: whichever member is emitted first reads a name the
	/// dump has not defined yet.
	Cycle,
	/// Reads a view on a cycle, directly or through others, so the dump defines
	/// one of its sources after it.
	BehindCycle,
}

/// An emission order for a set of views, and the members of it that order cannot
/// satisfy.
struct ViewOrder {
	/// Positions in the order they are to be emitted.
	order: Vec<usize>,
	/// Positions lying on a definition cycle. Named apart because no order
	/// replays them: whichever member is emitted first reads a name the dump has
	/// not defined yet.
	cyclic: HashSet<usize>,
	/// Positions that read a cycle without being on one. Equally unorderable —
	/// their sources are never placed — but a cycle is not what their own
	/// definition says, so they are reported for what they are.
	behind_cycle: HashSet<usize>,
}

/// The positions of `views` — each a name and the tables it selects from — in an
/// order where every view follows the views it reads.
///
/// Replaying a view's `DEFINE TABLE` recomputes it from its source tables, so a
/// view reading another view has to be defined after it. A source that is not
/// itself one of `views` — a stored table, already emitted, or a table the
/// export config excludes — places no constraint on the order.
///
/// Views that cannot be ordered — a definition cycle, which the catalog stores
/// and no single-pass order can satisfy — come last in their original order, and
/// are named in [`ViewOrder::cyclic`] so the caller can carry what their
/// definitions will not restore rather than the export looping or hiding it.
fn view_order(views: &[(&str, &[TableName])]) -> ViewOrder {
	let names: HashSet<&str> = views.iter().map(|(name, _)| *name).collect();
	let mut emitted: HashSet<&str> = HashSet::new();
	let mut ordered: Vec<usize> = Vec::with_capacity(views.len());
	let mut pending: Vec<usize> = (0..views.len()).collect();
	while !pending.is_empty() {
		let placed = ordered.len();
		let mut deferred = Vec::new();
		for i in pending {
			let (name, sources) = views[i];
			let ready =
				sources.iter().all(|s| !names.contains(s.as_str()) || emitted.contains(s.as_str()));
			if ready {
				emitted.insert(name);
				ordered.push(i);
			} else {
				deferred.push(i);
			}
		}
		if ordered.len() == placed {
			// Nothing became ready, so nothing left can be ordered after all of
			// its sources. Some of those lie on a cycle and the rest only read
			// one, and the two are reported apart.
			let cyclic = cyclic_members(views, &deferred);
			let behind_cycle = deferred.iter().copied().filter(|i| !cyclic.contains(i)).collect();
			ordered.extend(deferred);
			return ViewOrder {
				order: ordered,
				cyclic,
				behind_cycle,
			};
		}
		pending = deferred;
	}
	ViewOrder {
		order: ordered,
		cyclic: HashSet::new(),
		behind_cycle: HashSet::new(),
	}
}

/// The members of `stuck` that lie on a definition cycle.
///
/// Every position in `stuck` is unorderable, but only one with a path back to
/// itself through the others is in a cycle. The rest merely read one, and
/// reporting those as cyclic tells an operator something untrue about their
/// schema. `stuck` holds what one pass of [`view_order`] could not place, which
/// is at most the dump's views, so the walk is bounded by that.
fn cyclic_members(views: &[(&str, &[TableName])], stuck: &[usize]) -> HashSet<usize> {
	let position: HashMap<&str, usize> = stuck.iter().map(|&i| (views[i].0, i)).collect();
	let mut cyclic = HashSet::new();
	for &start in stuck {
		// Walk the sources that are themselves still stuck. `start` is on a
		// cycle exactly when the walk arrives back at it.
		let mut seen: HashSet<usize> = HashSet::new();
		let mut frontier = vec![start];
		while let Some(i) = frontier.pop() {
			for source in views[i].1 {
				let Some(&next) = position.get(source.as_str()) else {
					continue;
				};
				if next == start {
					cyclic.insert(start);
					frontier.clear();
					break;
				}
				if seen.insert(next) {
					frontier.push(next);
				}
			}
		}
	}
	cyclic
}

async fn export_table_structure(
	tx: &Transaction,
	ns: NamespaceId,
	db: DatabaseId,
	table: &TableDefinition,
	chn: &Sender<Vec<u8>>,
) -> Result<()> {
	chn.send(bytes!("-- ------------------------------")).await?;
	chn.send(bytes!(format!("-- TABLE: {}", InlineCommentDisplay(&table.name)))).await?;
	chn.send(bytes!("-- ------------------------------")).await?;
	chn.send(bytes!("")).await?;
	chn.send(bytes!(format!("{};", table.to_sql()))).await?;
	chn.send(bytes!("")).await?;
	let tb_name = table.name.clone();
	// Export all table field definitions with OVERWRITE to ensure
	// idempotent re-import (relation tables auto-generate in/out fields,
	// and array types generate sub-field definitions that would conflict).
	// A lightweight relation's only fields are the auto in/out pair, which
	// its table definition regenerates and whose explicit redefinition the
	// importer would reject — so no field lines are emitted for it.
	if crate::kvs::lightweight::lightweight_relation(&table.table_type).is_none() {
		let fields = tx.all_tb_fields(ns, db, &tb_name, None).await?;
		// The components a named `id` declares are derived from it, so the `id`
		// statement is their only definition; a line of their own would be refused
		// on import as a field that clashes with the record id.
		//
		// Order by `FieldDefinition::storage_name`, where every field's name is a
		// strict prefix of any definition nested in it, so a restore defines each
		// parent before replaying the element or nested definitions over what its
		// kind implies. When two stored keys in the band derive the same storage
		// name, keep the definition stored at that storage name — the one point
		// operations address — so the dump emits one statement per field path.
		let mut ordered: Vec<(String, &catalog::FieldDefinition)> = fields
			.iter()
			.filter(|field| !field.is_key_part())
			.map(|field| (catalog::FieldDefinition::storage_name(&field.name), field))
			.collect();
		if ordered.windows(2).all(|pair| pair[0].0 < pair[1].0) {
			for (_, field) in ordered {
				chn.send(bytes!(format!("{};", field.to_sql_overwrite()))).await?;
			}
		} else {
			ordered.sort_by(|a, b| a.0.cmp(&b.0));
			let mut idx = 0;
			while idx < ordered.len() {
				let name = &ordered[idx].0;
				let mut end = idx + 1;
				while end < ordered.len() && ordered[end].0 == *name {
					end += 1;
				}
				let sql = if end == idx + 1 {
					ordered[idx].1.to_sql_overwrite()
				} else if let Some(addressable) =
					tx.get_tb_field(ns, db, &tb_name, name, None).await?
				{
					addressable.to_sql_overwrite()
				} else {
					ordered[idx].1.to_sql_overwrite()
				};
				chn.send(bytes!(format!("{sql};"))).await?;
				idx = end;
			}
		}
	}
	chn.send(bytes!("")).await?;
	// Export all table index definitions for this table
	let indexes = tx.all_tb_indexes(ns, db, &tb_name, None).await?;
	for index in indexes.iter() {
		chn.send(bytes!(format!("{};", index.to_sql()))).await?;
	}
	chn.send(bytes!("")).await?;
	// Export all table event definitions for this table
	let events = tx.all_tb_events(ns, db, &tb_name, None).await?;
	for event in events.iter() {
		chn.send(bytes!(format!("{};", event.to_sql()))).await?;
	}
	chn.send(bytes!("")).await?;
	// Everything ok
	Ok(())
}

/// Default ceiling on the KV keys one emitted `INSERT` writes on re-import.
///
/// An import executes one statement per transaction, so how many records an
/// `INSERT` line carries decides how large a transaction is on the way back in.
/// What a transaction costs is not its record count but the number of keys those
/// records write, and a table's index set moves that by orders of magnitude: a
/// bare record writes one key, a relation record writes its record plus four
/// graph keys, an array-valued index expands per element, and a full-text index
/// writes up to one delta-log key per distinct term in the document.
///
/// When the exporting datastore enforces a tighter `transaction_max_write_keys`
/// guard, [`insert_record_budget`] clamps this ceiling down to that limit so an
/// export never outgrows the datastore's own import guard.
const INSERT_KEY_BUDGET: usize = 20_000;

/// Keys reserved from the statement budget for writes a statement makes once
/// however many records it carries: `OPTION IMPORT` table-conformance forfeit
/// and verification-job restart, a table changefeed entry, and headroom.
const KEYS_PER_STATEMENT: usize = 32;

/// Keys reserved per table index from the statement budget: recording a
/// column's value shape, writing a transaction-batched stats or count delta,
/// and enqueuing one compaction trigger at commit.
const KEYS_PER_INDEX_STATEMENT: usize = 3;

/// Base keys a record writes for itself, independent of edges, references, or
/// indexes.
const KEYS_PER_RECORD: usize = 2;

/// Additional keys a graph edge record (`INSERT RELATION`) writes beyond
/// [`KEYS_PER_RECORD`]: the four forward and reverse adjacency keys (`ltr`,
/// `etl`, `etr`, `rtl`), plus up to two endpoint `EdgeCacheKey` rewrites when
/// both endpoint tables configure `INLINE EDGES`.
const KEYS_PER_EDGE: usize = 6;

/// Table-scoped shared document-ID keys (`!dj` forward and `!dd` reverse)
/// written once per record when the table carries any index that assigns
/// document IDs.
const KEYS_PER_DOC_ID: usize = 2;

/// Keys charged per B-tree index entry (`Idx` or `Uniq`).
const KEYS_PER_VALUE_INDEX: usize = 2;

/// Keys a record writes per record id held in a `REFERENCE` field.
///
/// Each referenced id costs a reference key naming the back-link, and, when the
/// referenced table caps its back-references with `INLINE REFERENCES`, a rewrite
/// of that record's reference cache. The cache write happens only for a capped
/// target, so two is the ceiling rather than the going rate — the direction to
/// err in, since a group sized as though references were free is one whose
/// re-import can exceed the write-cardinality guard.
const KEYS_PER_REFERENCE: usize = 2;

/// Keys a full-text index writes per distinct indexed term in the document: its
/// ceiling share of the transaction's `!tx` delta log when no two records in
/// the group share vocabulary.
const KEYS_PER_FULLTEXT_TERM: usize = 1;

/// Fixed keys a full-text index writes per record regardless of document
/// length: the document's term map (`!dt`) and its length (`!dl`). The table's
/// shared doc-ID pair is accounted for once per record by [`KEYS_PER_DOC_ID`].
const KEYS_PER_FULLTEXT_RECORD: usize = 2;

/// Keys a vector index (`HNSW` or `DISKANN`) writes per record on the write
/// path: one coalesced pending-update entry (`!hw`/`!hr` or `!dw`) and one
/// pending-guard shard bump (`!hy` or `!dy`), with headroom. Both engines pack
/// all vectors extracted from one record into that single pending entry.
const KEYS_PER_VECTOR_INDEX: usize = 4;

/// Per-statement key budget available to the records of one emitted `INSERT`,
/// net of statement-level and per-index commit overhead.
///
/// Clamps [`INSERT_KEY_BUDGET`] to `max_write_keys` whenever the exporting
/// datastore configures `transaction_max_write_keys > 0` below the default
/// ceiling. Saturates at zero for tiny limits; [`InsertGroup`] still admits one
/// record into an empty group so progress is guaranteed.
fn insert_record_budget(max_write_keys: Option<NonZeroU64>, index_count: usize) -> usize {
	let ceiling = max_write_keys.map_or(INSERT_KEY_BUDGET, |limit| {
		INSERT_KEY_BUDGET.min(usize::try_from(limit.get()).unwrap_or(usize::MAX))
	});
	let overhead =
		KEYS_PER_STATEMENT.saturating_add(index_count.saturating_mul(KEYS_PER_INDEX_STATEMENT));
	ceiling.saturating_sub(overhead)
}

/// Whether `col` stores an array value as a single composite entry rather than
/// expanding its elements (`Part::Flatten`, matching `surrealdb_idx`).
fn stores_arrays_whole(col: &Idiom) -> bool {
	matches!(col.0.last(), Some(&Part::Flatten))
}

/// The number of B-tree index entries (`Idx` / `Uniq`) a record produces from
/// its evaluated column `values`.
///
/// Matches `surrealdb_idx::index::Combinator`: each non-flattened `Array`
/// column expands to `len.max(1)` positions (an empty array still yields one
/// empty-slot combination) and every other value or flattened column yields 1,
/// combined by cartesian product across columns.
fn btree_fan_out(values: &[val::Value], cols: &[Idiom]) -> usize {
	values.iter().zip(cols).fold(1usize, |acc, (value, col)| {
		let factor = match value {
			val::Value::Array(arr) if !stores_arrays_whole(col) => arr.len().max(1),
			val::Value::None
			| val::Value::Null
			| val::Value::Bool(_)
			| val::Value::Number(_)
			| val::Value::String(_)
			| val::Value::Duration(_)
			| val::Value::Datetime(_)
			| val::Value::Date(_)
			| val::Value::Time(_)
			| val::Value::Timestamp(_)
			| val::Value::Interval(_)
			| val::Value::Uuid(_)
			| val::Value::Array(_)
			| val::Value::Set(_)
			| val::Value::Object(_)
			| val::Value::Geometry(_)
			| val::Value::Bytes(_)
			| val::Value::Table(_)
			| val::Value::RecordId(_)
			| val::Value::File(_)
			| val::Value::Regex(_)
			| val::Value::Range(_)
			| val::Value::Closure(_) => 1,
		};
		acc.saturating_mul(factor)
	})
}

/// Upper bound on the Hilbert-cell index entries a `SPATIAL` index writes for
/// evaluated column `values`.
///
/// Leading prefix columns expand via [`btree_fan_out`], and each geometry
/// element in the trailing spatial column writes at most `max_cells` covering
/// cells.
fn spatial_fan_out(values: &[val::Value], cols: &[Idiom], max_cells: usize) -> usize {
	let Some((last, prefix)) = values.split_last() else {
		return 0;
	};
	let prefix_cols = &cols[..prefix.len().min(cols.len())];
	let prefix_entries = btree_fan_out(prefix, prefix_cols);
	let trailing_geometries = match last {
		val::Value::None | val::Value::Null => 0,
		val::Value::Array(arr) => arr.iter().fold(0usize, |acc, elem| {
			let slots = match elem {
				val::Value::None | val::Value::Null => 0,
				val::Value::Set(set) => set.len(),
				val::Value::Bool(_)
				| val::Value::Number(_)
				| val::Value::String(_)
				| val::Value::Duration(_)
				| val::Value::Datetime(_)
				| val::Value::Date(_)
				| val::Value::Time(_)
				| val::Value::Timestamp(_)
				| val::Value::Interval(_)
				| val::Value::Uuid(_)
				| val::Value::Array(_)
				| val::Value::Object(_)
				| val::Value::Geometry(_)
				| val::Value::Bytes(_)
				| val::Value::Table(_)
				| val::Value::RecordId(_)
				| val::Value::File(_)
				| val::Value::Regex(_)
				| val::Value::Range(_)
				| val::Value::Closure(_) => 1,
			};
			acc.saturating_add(slots)
		}),
		val::Value::Set(set) => set.len(),
		val::Value::Bool(_)
		| val::Value::Number(_)
		| val::Value::String(_)
		| val::Value::Duration(_)
		| val::Value::Datetime(_)
		| val::Value::Date(_)
		| val::Value::Time(_)
		| val::Value::Timestamp(_)
		| val::Value::Interval(_)
		| val::Value::Uuid(_)
		| val::Value::Object(_)
		| val::Value::Geometry(_)
		| val::Value::Bytes(_)
		| val::Value::Table(_)
		| val::Value::RecordId(_)
		| val::Value::File(_)
		| val::Value::Regex(_)
		| val::Value::Range(_)
		| val::Value::Closure(_) => 1,
	};
	prefix_entries.saturating_mul(trailing_geometries.saturating_mul(max_cells))
}

/// The number of reference keys one record produces for a `REFERENCE` field.
///
/// A reference field holds record ids, and one key is written per distinct id it
/// names — so an `array<record<person>>` holding 20 ids writes 20 keys from a
/// single field. The count is taken over the field's walked occurrences on the
/// record itself, so a record holding none pays zero and a record holding many
/// pays for every id it carries.
fn reference_fan_out(data: &val::Value, name: &Idiom) -> usize {
	fn record_ids(v: &val::Value) -> usize {
		match v {
			val::Value::Array(a) => a.iter().filter(|v| v.is_record()).count(),
			val::Value::Set(set) => set.iter().filter(|v| v.is_record()).count(),
			val::Value::RecordId(_) => 1,
			val::Value::None
			| val::Value::Null
			| val::Value::Bool(_)
			| val::Value::Number(_)
			| val::Value::String(_)
			| val::Value::Duration(_)
			| val::Value::Datetime(_)
			| val::Value::Date(_)
			| val::Value::Time(_)
			| val::Value::Timestamp(_)
			| val::Value::Interval(_)
			| val::Value::Uuid(_)
			| val::Value::Object(_)
			| val::Value::Geometry(_)
			| val::Value::Bytes(_)
			| val::Value::Table(_)
			| val::Value::File(_)
			| val::Value::Regex(_)
			| val::Value::Range(_)
			| val::Value::Closure(_) => 0,
		}
	}
	let mut ids = 0usize;
	data.walk_ref(name, &mut |v| ids = ids.saturating_add(record_ids(v)));
	ids
}

/// Whether `record` is exported through `INSERT RELATION [ … ];` rather than
/// `INSERT [ … ];`.
fn is_edge_record(record: &Record) -> bool {
	record.is_edge()
		&& matches!(record.data.pick(&IN), val::Value::RecordId(_))
		&& matches!(record.data.pick(&OUT), val::Value::RecordId(_))
}

/// Per-index state compiled once per table to upper-bound each record's write
/// keys as rows stream out.
enum IndexPricing {
	/// `Idx` or `Uniq` B-tree index.
	BTree {
		cols: Vec<Idiom>,
		entry: PhysicalIndexEntry,
	},
	/// `FullText` search index, priced by running its analyzer per record.
	FullText {
		entry: PhysicalIndexEntry,
		fulltext: FullTextIndex,
	},
	/// `Spatial` index, priced by prefix fan-out times covering cell ceiling.
	Spatial {
		cols: Vec<Idiom>,
		entry: PhysicalIndexEntry,
		max_cells: usize,
	},
	/// `Hnsw` or `DiskAnn` vector index (coalesced per-record pending write).
	Vector,
	/// `Count` index (transaction-batched delta only; zero per-record keys).
	Count,
	/// An index whose clause or analyzer could not be opened in this build
	/// (e.g. optional cargo feature disabled); forces one record per statement.
	Unpriceable,
}

/// Compiled schema state for pricing individual records of one table and
/// bounding each emitted `INSERT` / `INSERT RELATION` group.
struct TablePricing {
	record_budget: usize,
	uses_doc_ids: bool,
	reference_fields: Vec<Idiom>,
	indexes: Vec<IndexPricing>,
}

impl TablePricing {
	async fn new(
		exec: &ExecutionContext,
		ns: NamespaceId,
		db: DatabaseId,
		table: &TableDefinition,
		indexes: &[catalog::IndexDefinition],
		fields: &[catalog::FieldDefinition],
		max_write_keys: Option<NonZeroU64>,
	) -> Result<Self> {
		let record_budget = insert_record_budget(max_write_keys, indexes.len());
		let reference_fields =
			fields.iter().filter(|fd| fd.reference.is_some()).map(|fd| fd.name.clone()).collect();
		let uses_doc_ids = indexes.iter().any(|ix| match ix.index {
			catalog::Index::Idx
			| catalog::Index::Uniq
			| catalog::Index::FullText(_)
			| catalog::Index::Spatial
			| catalog::Index::Hnsw(_)
			| catalog::Index::DiskAnn(_) => true,
			catalog::Index::Count(_) => false,
		});
		let key_structure = catalog::table_key(table, fields)
			.filter(|key| key.origin == catalog::KeyOrigin::IdField);
		let planner = Planner::new(exec.ctx(), exec.function_registry());
		let spatial_max_cells = CoverConfig::default_index().max_cells;
		let mut compiled_indexes = Vec::with_capacity(indexes.len());

		for ix in indexes {
			let pricing = match &ix.index {
				catalog::Index::Count(_) => IndexPricing::Count,
				catalog::Index::Hnsw(_) | catalog::Index::DiskAnn(_) => IndexPricing::Vector,
				catalog::Index::Idx | catalog::Index::Uniq => {
					match index_entry_physical(ix, &planner, key_structure.as_deref()).await {
						Ok(entry) => IndexPricing::BTree {
							cols: ix.cols.clone(),
							entry,
						},
						Err(_) => {
							exec.ctx().expect_not_done(None).await?;
							IndexPricing::Unpriceable
						}
					}
				}
				catalog::Index::Spatial => {
					match index_entry_physical(ix, &planner, key_structure.as_deref()).await {
						Ok(entry) => IndexPricing::Spatial {
							cols: ix.cols.clone(),
							entry,
							max_cells: spatial_max_cells,
						},
						Err(_) => {
							exec.ctx().expect_not_done(None).await?;
							IndexPricing::Unpriceable
						}
					}
				}
				catalog::Index::FullText(_) => {
					let entry =
						match index_entry_physical(ix, &planner, key_structure.as_deref()).await {
							Ok(entry) => entry,
							Err(_) => {
								exec.ctx().expect_not_done(None).await?;
								compiled_indexes.push(IndexPricing::Unpriceable);
								continue;
							}
						};
					match IndexOperation::create_fulltext_index(exec.ctx(), ns, db, ix, None).await
					{
						Ok(Some(fulltext)) => IndexPricing::FullText {
							entry,
							fulltext,
						},
						Ok(None) => IndexPricing::Unpriceable,
						Err(_) => {
							exec.ctx().expect_not_done(None).await?;
							IndexPricing::Unpriceable
						}
					}
				}
			};
			compiled_indexes.push(pricing);
		}

		Ok(Self {
			record_budget,
			uses_doc_ids,
			reference_fields,
			indexes: compiled_indexes,
		})
	}

	/// Upper-bounds the KV write slots re-importing `record` can reserve.
	async fn keys_for_record(
		&self,
		record: &Record,
		is_edge: bool,
		exec: &ExecutionContext,
		az_fn: &StreamingAnalyzerFunction<'_>,
	) -> Result<usize> {
		let mut keys = KEYS_PER_RECORD;
		if is_edge {
			keys = keys.saturating_add(KEYS_PER_EDGE);
		}
		if self.uses_doc_ids {
			keys = keys.saturating_add(KEYS_PER_DOC_ID);
		}
		for field in &self.reference_fields {
			let refs = reference_fan_out(&record.data, field);
			keys = keys.saturating_add(KEYS_PER_REFERENCE.saturating_mul(refs));
		}
		for ix in &self.indexes {
			let index_keys = match ix {
				IndexPricing::Count => 0,
				IndexPricing::Vector => KEYS_PER_VECTOR_INDEX,
				IndexPricing::Unpriceable => return Ok(usize::MAX),
				IndexPricing::BTree {
					cols,
					entry,
				} => match entry.values(&record.data, exec).await {
					Ok(Some(values)) => {
						KEYS_PER_VALUE_INDEX.saturating_mul(btree_fan_out(&values, cols))
					}
					Ok(None) => 0,
					Err(_) => {
						exec.ctx().expect_not_done(None).await?;
						return Ok(usize::MAX);
					}
				},
				IndexPricing::Spatial {
					cols,
					entry,
					max_cells,
				} => match entry.values(&record.data, exec).await {
					Ok(Some(values)) => spatial_fan_out(&values, cols, *max_cells),
					Ok(None) => 0,
					Err(_) => {
						exec.ctx().expect_not_done(None).await?;
						return Ok(usize::MAX);
					}
				},
				IndexPricing::FullText {
					entry,
					fulltext,
				} => {
					let values = match entry.values(&record.data, exec).await {
						Ok(Some(values)) => values,
						Ok(None) => continue,
						Err(_) => {
							exec.ctx().expect_not_done(None).await?;
							return Ok(usize::MAX);
						}
					};
					match fulltext.distinct_terms(az_fn, values).await {
						Ok(terms) => KEYS_PER_FULLTEXT_RECORD
							.saturating_add(terms.saturating_mul(KEYS_PER_FULLTEXT_TERM)),
						Err(_) => {
							exec.ctx().expect_not_done(None).await?;
							return Ok(usize::MAX);
						}
					}
				}
			};
			keys = keys.saturating_add(index_keys);
		}
		Ok(keys)
	}
}

/// Accumulates rendered records for one `INSERT [ … ];` or
/// `INSERT RELATION [ … ];` statement under a per-statement key budget and
/// record-count cap.
///
/// An empty group always admits its first record even when that single record's
/// cost exceeds `record_budget`, so a single oversized document or a tiny
/// configured `transaction_max_write_keys` still exports one record per
/// statement rather than stalling. Once non-empty, [`Self::would_overflow`]
/// signals that the caller must flush before pushing a record that would carry
/// the group past `max_records` or `record_budget`.
struct InsertGroup {
	prefix: &'static str,
	sql: String,
	records: usize,
	keys: usize,
	record_budget: usize,
	max_records: usize,
}

impl InsertGroup {
	fn new(prefix: &'static str, record_budget: usize, batch_size: u32) -> Self {
		Self {
			prefix,
			sql: String::new(),
			records: 0,
			keys: 0,
			record_budget,
			max_records: batch_size.max(1) as usize,
		}
	}

	fn is_empty(&self) -> bool {
		self.records == 0
	}

	fn would_overflow(&self, record_keys: usize) -> bool {
		if self.records == 0 {
			return false;
		}
		self.records >= self.max_records
			|| self.keys.checked_add(record_keys).is_none_or(|next| next > self.record_budget)
	}

	fn push(&mut self, record_sql: &str, record_keys: usize) {
		if !self.sql.is_empty() {
			self.sql.push_str(", ");
		}
		self.sql.push_str(record_sql);
		self.records += 1;
		self.keys = self.keys.saturating_add(record_keys);
	}

	fn take_statement(&mut self) -> Option<String> {
		if self.is_empty() {
			return None;
		}
		let body = std::mem::take(&mut self.sql);
		self.records = 0;
		self.keys = 0;
		Some(format!("{} [ {} ];", self.prefix, body))
	}

	async fn flush(&mut self, chn: &Sender<Vec<u8>>) -> Result<()> {
		if let Some(stmt) = self.take_statement() {
			chn.send(bytes!(stmt)).await?;
		}
		Ok(())
	}
}

#[expect(clippy::too_many_arguments)]
async fn export_table_data(
	tx: &Transaction,
	exec: &ExecutionContext,
	ns: NamespaceId,
	db: DatabaseId,
	table: &TableDefinition,
	chn: &Sender<Vec<u8>>,
	batch_size: u32,
	max_write_keys: Option<NonZeroU64>,
) -> Result<()> {
	chn.send(bytes!("-- ------------------------------")).await?;
	chn.send(bytes!(format!("-- TABLE DATA: {}", InlineCommentDisplay(&table.name)))).await?;
	chn.send(bytes!("-- ------------------------------")).await?;
	chn.send(bytes!("")).await?;

	let tb_name = table.name.clone();

	// A lightweight relation has no record range; its edges are enumerated
	// from its IN tables' adjacency and emitted as the `RELATE` statements
	// that recreate them — deterministic canonical ids make the round trip
	// idempotent.
	if let Some(rel) = crate::kvs::lightweight::lightweight_relation(&table.table_type) {
		let mut scanner = crate::kvs::lightweight::LightweightEdgeScanner::new(
			tx,
			ns,
			db,
			&tb_name,
			rel,
			surrealdb_kvs::Direction::Forward,
			None,
			None,
		);
		loop {
			let batch = scanner.next_batch(batch_size).await?;
			if batch.is_empty() {
				break;
			}
			let mut statements = String::new();
			for edge in &batch {
				let Some((l, r)) = crate::kvs::lightweight::edge_parts(&edge.key) else {
					continue;
				};
				statements.push_str(&format!(
					"RELATE {} -> {} -> {};\n",
					l.to_sql(),
					EscapeIdent(tb_name.as_str()).to_sql(),
					r.to_sql()
				));
			}
			chn.send(bytes!(statements)).await?;
		}
		chn.send(bytes!("")).await?;
		return Ok(());
	}

	// A record's value decodes only with its own key's record id, so the table's
	// records are read as bytes, decoded and migrated once, priced individually,
	// and accumulated into bounded `INSERT` statements.
	let records = RecordPrefix {
		ns,
		db,
		tb: Cow::Borrowed(&tb_name),
	};
	let mut next = Some(records.range()?);
	// The table's layouts, loaded on the first row that names a generation above 0.
	let mut layouts = LayoutSet::new(ns, db, None);
	// The steps a row stamped before them is brought through; none for a table
	// that has run no migration.
	let replay = crate::exec::migrate::replay_for(exec, &tb_name, None)
		.await
		.map_err(crate::exec::migrate::into_error)?;
	// Compiled lazily on the first non-empty batch so empty tables skip catalog
	// and analyzer setup altogether.
	let mut pricing: Option<TablePricing> = None;
	let az_fn = StreamingAnalyzerFunction::new(exec);

	while let Some(rng) = next {
		let batch = tx.batch_keys_vals_raw(rng, batch_size, None).await?;
		// What a batch leaves unread is a tail of the same region, so the bound that
		// produced the range is the one that wraps the continuation.
		next = batch.next.map(|rng| records.raw(rng));
		// If there are no values, return early.
		if batch.result.is_empty() {
			break;
		}
		let pricing = match &pricing {
			Some(pricing) => pricing,
			None => {
				let indexes = tx.all_tb_indexes(ns, db, &tb_name, None).await?;
				let fields = tx.all_tb_fields(ns, db, &tb_name, None).await?;
				pricing.insert(
					TablePricing::new(exec, ns, db, table, &indexes, &fields, max_write_keys)
						.await?,
				)
			}
		};
		// Each row's generation is checked before any row is decoded.
		let mut stamps = Vec::with_capacity(batch.result.len());
		for (_, value) in &batch.result {
			stamps.push(layouts.admit(tx, &tb_name, value).await?);
		}
		// The layouts that admitted the batch's rows: a packed row is decoded with them. The set
		// holds none when no row names a generation above 0, and no row is then packed.
		let table_layouts = layouts.layouts_of(&tb_name).map(|held| &**held);
		let rows = RowSource {
			exec,
			layouts: table_layouts,
			replay: replay.as_ref(),
		};
		export_regular_data(&batch.result, &stamps, &rows, pricing, &az_fn, batch_size, chn)
			.await?;
	}

	chn.send(bytes!("")).await?;
	Ok(())
}

/// What a batch of a table's rows is decoded with and read through.
struct RowSource<'a> {
	/// The context the steps are evaluated in.
	exec: &'a ExecutionContext,
	/// The layouts that admitted the rows, which a packed row is decoded with.
	layouts: Option<&'a catalog::TableLayouts>,
	/// The table's migration steps, `None` for a table that has run none.
	replay: Option<&'a crate::exec::migrate::Replay>,
}

impl RowSource<'_> {
	/// The record stored under `key` as a read of it sees it: decoded, and brought through the
	/// steps of its table the generation `stamp` it was admitted at has not passed.
	async fn read(
		&self,
		key: &[u8],
		value: &[u8],
		stamp: Option<catalog::Generation>,
	) -> Result<Record> {
		let key = RecordKey::decode_key(key)?;
		let rid = crate::val::RecordId {
			table: key.tb.into_owned(),
			key: key.id.into_owned(),
		};
		let mut record = Record::decode_admitted(value, self.layouts, rid)?;
		if let Some(replay) = self.replay {
			replay
				.apply(self.exec, &mut record.data, stamp)
				.await
				.map_err(crate::exec::migrate::into_error)?;
		}
		Ok(record)
	}
}

/// Streams a scan batch of decoded records into bounded `INSERT [ … ];` and
/// `INSERT RELATION [ … ];` statements, pricing each record individually and
/// flushing an accumulator before adding any record that would carry it past
/// the statement key budget.
async fn export_regular_data(
	regular_values: &[(Vec<u8>, Vec<u8>)],
	stamps: &[Option<catalog::Generation>],
	rows: &RowSource<'_>,
	pricing: &TablePricing,
	az_fn: &StreamingAnalyzerFunction<'_>,
	batch_size: u32,
	chn: &Sender<Vec<u8>>,
) -> Result<()> {
	let mut normal = InsertGroup::new("INSERT", pricing.record_budget, batch_size);
	let mut relate = InsertGroup::new("INSERT RELATION", pricing.record_budget, batch_size);

	for ((k, v), stamp) in regular_values.iter().zip(stamps) {
		let record = rows.read(k, v, *stamp).await?;
		let is_edge = is_edge_record(&record);
		let record_keys = pricing.keys_for_record(&record, is_edge, rows.exec, az_fn).await?;
		let group = if is_edge {
			&mut relate
		} else {
			&mut normal
		};
		if group.would_overflow(record_keys) {
			group.flush(chn).await?;
		}
		group.push(&record.data.to_sql(), record_keys);
	}

	normal.flush(chn).await?;
	relate.flush(chn).await?;
	Ok(())
}

pub(crate) fn define_access_statement_from_definition(
	base: Base,
	def: &catalog::AccessDefinition,
) -> DefineAccessStatement {
	fn convert_algorithm(access: catalog::Algorithm) -> Algorithm {
		match &access {
			catalog::Algorithm::EdDSA => Algorithm::EdDSA,
			catalog::Algorithm::Es256 => Algorithm::Es256,
			catalog::Algorithm::Es384 => Algorithm::Es384,
			catalog::Algorithm::Es512 => Algorithm::Es512,
			catalog::Algorithm::Hs256 => Algorithm::Hs256,
			catalog::Algorithm::Hs384 => Algorithm::Hs384,
			catalog::Algorithm::Hs512 => Algorithm::Hs512,
			catalog::Algorithm::Ps256 => Algorithm::Ps256,
			catalog::Algorithm::Ps384 => Algorithm::Ps384,
			catalog::Algorithm::Ps512 => Algorithm::Ps512,
			catalog::Algorithm::Rs256 => Algorithm::Rs256,
			catalog::Algorithm::Rs384 => Algorithm::Rs384,
			catalog::Algorithm::Rs512 => Algorithm::Rs512,
		}
	}

	fn convert_jwt_access(access: &catalog::JwtAccess) -> JwtAccess {
		JwtAccess {
			verify: match &access.verify {
				catalog::JwtAccessVerify::Key(k) => JwtAccessVerify::Key(JwtAccessVerifyKey {
					alg: convert_algorithm(k.alg),
					key: Expr::Literal(Literal::String(k.key.as_str().into())),
				}),
				catalog::JwtAccessVerify::Jwks(j) => JwtAccessVerify::Jwks(JwtAccessVerifyJwks {
					url: Expr::Literal(Literal::String(j.url.as_str().into())),
				}),
			},
			issue: access.issue.as_ref().map(|x| JwtAccessIssue {
				alg: convert_algorithm(x.alg),
				key: Expr::Literal(Literal::String(x.key.as_str().into())),
			}),
			audience: access.audience.as_ref().map(|a| {
				a.iter().map(|s| Expr::Literal(Literal::String(s.as_str().into()))).collect()
			}),
		}
	}

	fn convert_bearer_access(access: &catalog::BearerAccess) -> BearerAccess {
		BearerAccess {
			kind: match access.kind {
				catalog::BearerAccessType::Bearer => BearerAccessType::Bearer,
				catalog::BearerAccessType::Refresh => BearerAccessType::Refresh,
			},
			subject: match access.subject {
				catalog::BearerAccessSubject::Record => BearerAccessSubject::Record,
				catalog::BearerAccessSubject::User => BearerAccessSubject::User,
			},
			jwt: convert_jwt_access(&access.jwt),
		}
	}

	DefineAccessStatement {
		kind: DefineKind::Default,
		base,
		name: Expr::Idiom(Idiom::field(def.name.clone())),
		duration: AccessDuration {
			grant: def
				.grant_duration
				.map(|v| Expr::Literal(Literal::Duration(val::Duration(v))))
				.unwrap_or(Expr::Literal(Literal::None)),
			token: def
				.token_duration
				.map(|v| Expr::Literal(Literal::Duration(val::Duration(v))))
				.unwrap_or(Expr::Literal(Literal::None)),
			session: def
				.session_duration
				.map(|v| Expr::Literal(Literal::Duration(val::Duration(v))))
				.unwrap_or(Expr::Literal(Literal::None)),
		},
		comment: def
			.comment
			.clone()
			.map(|x| Expr::Literal(Literal::String(x.into())))
			.unwrap_or(Expr::Literal(Literal::None)),
		authenticate: def.authenticate.clone(),
		context: def.context.clone(),
		access_type: match &def.access_type {
			catalog::AccessType::Record(record_access) => {
				AccessType::Record(Box::new(RecordAccess {
					signup: def.signup.clone(),
					signin: def.signin.clone(),
					jwt: convert_jwt_access(&record_access.jwt),
					bearer: record_access.bearer.as_ref().map(convert_bearer_access),
				}))
			}
			catalog::AccessType::Jwt(jwt_access) => AccessType::Jwt(convert_jwt_access(jwt_access)),
			catalog::AccessType::Bearer(bearer_access) => {
				AccessType::Bearer(convert_bearer_access(bearer_access))
			}
		},
	}
}

pub(crate) fn define_analyzer_statement_from_definition(
	def: &catalog::AnalyzerDefinition,
) -> DefineAnalyzerStatement {
	DefineAnalyzerStatement {
		kind: DefineKind::Default,
		name: Expr::Idiom(Idiom::field(def.name.clone())),
		function: def.function.clone(),
		tokenizers: def.tokenizers.clone(),
		filters: def.filters.clone(),
		comment: def
			.comment
			.as_ref()
			.map(|x| Expr::Literal(Literal::String(x.as_str().into())))
			.unwrap_or(Expr::Literal(Literal::None)),
	}
}

pub(crate) fn define_user_statement_from_definition(
	base: Base,
	def: &catalog::UserDefinition,
) -> DefineUserStatement {
	DefineUserStatement {
		kind: DefineKind::Default,
		base,
		name: Expr::Idiom(Idiom::field(def.name.clone())),
		pending_password: None,
		hash_is_set: true,
		hash: def.hash.clone(),
		code: def.code.clone(),
		roles: def.roles.clone(),
		duration: UserDuration {
			token: def
				.token_duration
				.map(|x| Expr::Literal(Literal::Duration(val::Duration::from(x))))
				.unwrap_or(Expr::Literal(Literal::None)),
			session: def
				.session_duration
				.map(|x| Expr::Literal(Literal::Duration(val::Duration::from(x))))
				.unwrap_or(Expr::Literal(Literal::None)),
		},
		comment: def
			.comment
			.as_ref()
			.map(|x| Expr::Literal(Literal::String(x.as_str().into())))
			.unwrap_or(Expr::Literal(Literal::None)),
		scram: def.scram.clone(),
	}
}

/// `types` ordered so that every type follows the types its body, checks, default and permissions
/// name, and otherwise in the order given. A type that names one not among `types` is placed as if
/// it named nothing.
fn in_dependency_order(
	types: &[crate::catalog::TypeDefinition],
) -> Vec<&crate::catalog::TypeDefinition> {
	fn visit<'a>(
		index: usize,
		types: &'a [crate::catalog::TypeDefinition],
		state: &mut [u8],
		out: &mut Vec<&'a crate::catalog::TypeDefinition>,
	) {
		// 0: unvisited, 1: on the path, 2: placed. A type on the path is a cycle, which the
		// catalog refuses at definition, and is placed where it is reached.
		if state[index] != 0 {
			return;
		}
		state[index] = 1;
		let mut names = types[index].referenced_types();
		if let crate::catalog::Permission::Specific(expr) = &types[index].permissions {
			crate::expr::visit::each_named_type_in_expr(expr, &mut |name| {
				if !names.iter().any(|n| n == name) {
					names.push(name.to_owned());
				}
			});
		}
		for name in names {
			if let Some(next) = types.iter().position(|t| t.name.as_str() == name) {
				visit(next, types, state, out);
			}
		}
		state[index] = 2;
		out.push(&types[index]);
	}
	let mut state = vec![0u8; types.len()];
	let mut out = Vec::with_capacity(types.len());
	for index in 0..types.len() {
		visit(index, types, &mut state, &mut out);
	}
	out
}

#[cfg(test)]
mod tests {
	use std::num::NonZeroU64;

	use super::{
		HashSet, INSERT_KEY_BUDGET, Idiom, InsertGroup, Part, TableName, btree_fan_out,
		insert_record_budget, view_order,
	};
	use crate::val;

	/// The fewest keys a statement writes once, whatever its group size: one index
	/// whose maintenance is batched per transaction contributes a delta entry and a
	/// compaction-queue entry at commit. Stated here rather than read from the
	/// allowance, so this measures the grouping against what a statement costs
	/// instead of against the number the grouping already used.
	const STATEMENT_FLOOR: usize = 2;

	/// Runs `costs` through [`InsertGroup`] and returns `(records_in_group, keys_in_group)`
	/// for each emitted statement.
	fn group_costs(
		record_budget: usize,
		batch_size: u32,
		costs: impl IntoIterator<Item = usize>,
	) -> Vec<(usize, usize)> {
		let mut group = InsertGroup::new("INSERT", record_budget, batch_size);
		let mut emitted = Vec::new();
		for cost in costs {
			if group.would_overflow(cost) {
				emitted.push((group.records, group.keys));
				let _ = group.take_statement();
			}
			group.push("{}", cost);
		}
		if !group.is_empty() {
			emitted.push((group.records, group.keys));
		}
		emitted
	}

	/// A group's records must leave room for what the statement writes once, or a
	/// group whose per-record cost divides the budget evenly lands exactly on it and
	/// is carried over by the statement's own entries.
	#[test]
	fn a_group_leaves_room_for_what_the_statement_itself_writes() {
		// A per-record cost that divides the whole budget evenly, which is the only
		// shape where the last record and the statement's entries compete.
		let per_record = 100;
		assert_eq!(INSERT_KEY_BUDGET % per_record, 0, "the case only bites on an exact division");
		let budget = insert_record_budget(None, 1);
		let groups = group_costs(budget, u32::MAX, std::iter::repeat_n(per_record, 200));
		assert_eq!(groups.len(), 2, "the 200th record must spill into a second statement");
		let (first_records, first_keys) = groups[0];
		assert!(
			first_keys + STATEMENT_FLOOR <= INSERT_KEY_BUDGET,
			"a group of {first_records} at {per_record} keys each writes {first_keys} plus the \
			 statement's own, over a budget of {INSERT_KEY_BUDGET}"
		);
	}

	/// The scan batch stays the bound a deployment configures, and a record too
	/// expensive to share a statement still gets one of its own.
	#[test]
	fn grouping_respects_the_batch_and_never_reaches_zero() {
		let budget = insert_record_budget(None, 0);
		assert_eq!(
			group_costs(budget, 10, std::iter::repeat_n(1, 25)),
			vec![(10, 10), (10, 10), (5, 5)],
			"a cheap record groups at the batch"
		);
		assert_eq!(
			group_costs(budget, 10, [INSERT_KEY_BUDGET * 2, INSERT_KEY_BUDGET * 2]),
			vec![(1, INSERT_KEY_BUDGET * 2), (1, INSERT_KEY_BUDGET * 2)],
			"a record costing more than the whole budget still gets a statement of its own"
		);
		assert_eq!(
			group_costs(budget, 10, std::iter::repeat_n(0, 10)),
			vec![(10, 0)],
			"a zero cost caps cleanly at the batch"
		);
	}

	/// A deployment configuring `transaction_max_write_keys` below
	/// `INSERT_KEY_BUDGET` clamps the statement budget down to its own guard,
	/// while a tiny limit smaller than statement overhead still emits one record
	/// per statement.
	#[test]
	fn budget_clamps_to_configured_transaction_max_write_keys() {
		let tighter = NonZeroU64::new(5_000).expect("non-zero");
		let looser = NonZeroU64::new(100_000).expect("non-zero");
		let tiny = NonZeroU64::new(10).expect("non-zero");

		let tighter_budget = insert_record_budget(Some(tighter), 1);
		assert!(tighter_budget + STATEMENT_FLOOR <= 5_000);
		assert_eq!(insert_record_budget(Some(looser), 1), insert_record_budget(None, 1));
		assert_eq!(insert_record_budget(Some(tiny), 1), 0);
		assert_eq!(
			group_costs(insert_record_budget(Some(tiny), 1), 100, [2, 2, 2]),
			vec![(1, 2), (1, 2), (1, 2)],
			"a saturated zero budget must still emit one record per statement"
		);
	}

	/// Skewed record costs flush the open group as soon as the next record would
	/// push it past the budget, rather than sizing the whole batch from a mean or
	/// head sample.
	#[test]
	fn skewed_records_flush_before_exceeding_budget() {
		let budget = insert_record_budget(None, 1);
		let costs = std::iter::repeat_n(7usize, 992).chain(std::iter::repeat_n(10_006usize, 8));
		let groups = group_costs(budget, 1000, costs);
		for (records, keys) in &groups {
			assert!(*records >= 1);
			assert!(
				*keys <= budget,
				"every group of priceable records must stay within {budget}, got {keys} \
				 ({groups:?})"
			);
		}
		assert_eq!(groups.iter().map(|(r, _)| *r).sum::<usize>(), 1000);
	}

	/// Multi-column B-tree indexes expand non-flattened array columns by cartesian
	/// product, while a `Part::Flatten` column stores its array whole as a single
	/// entry.
	#[test]
	fn btree_fan_out_multiplies_non_flattened_array_columns() {
		let plain_a = Idiom::field("a");
		let plain_b = Idiom::field("b");
		let mut flattened = Idiom::field("a");
		flattened.0.push(Part::Flatten);

		let arr3 = val::Value::Array(
			vec![val::Value::from(1), val::Value::from(2), val::Value::from(3)].into(),
		);
		let arr4 = val::Value::Array(
			vec![
				val::Value::from(1),
				val::Value::from(2),
				val::Value::from(3),
				val::Value::from(4),
			]
			.into(),
		);
		let empty = val::Value::Array(val::Array::new());

		assert_eq!(btree_fan_out(&[arr3.clone(), arr4], &[plain_a.clone(), plain_b]), 12);
		assert_eq!(btree_fan_out(&[arr3], &[flattened]), 1);
		assert_eq!(btree_fan_out(&[empty], &[plain_a]), 1);
	}

	/// A view's definition recomputes it from its sources, so a view reading
	/// another view has to come after it however the two sort by name.
	#[test]
	fn a_view_follows_the_views_it_reads() {
		let person = [TableName::from("person")];
		let zz = [TableName::from("zz_view")];
		// Name order puts the dependent first, which is the case a plain walk
		// of the table list gets wrong.
		let views = [("bb_vv", &zz[..]), ("zz_view", &person[..])];
		assert_eq!(view_order(&views).order, vec![1, 0]);
	}

	/// A source that is not itself being emitted here — a stored table, or one
	/// the export config excludes — places no constraint on the order.
	#[test]
	fn a_source_outside_the_set_does_not_defer_a_view() {
		let person = [TableName::from("person")];
		let views = [("aa_view", &person[..]), ("zz_view", &person[..])];
		assert_eq!(view_order(&views).order, vec![0, 1]);
	}

	/// A view that only reads a cycle is not itself in one. Both are emitted and
	/// both carry their rows, but the reason the dump states has to be true of
	/// the table it names.
	#[test]
	fn a_view_behind_a_cycle_is_not_reported_as_being_in_it() {
		let b = [TableName::from("b")];
		let c = [TableName::from("c")];
		let d = [TableName::from("d")];
		let c_again = [TableName::from("c")];
		// `a` reads `b` reads `c`, and `c` and `d` read each other.
		let views = [("a", &b[..]), ("b", &c[..]), ("c", &d[..]), ("d", &c_again[..])];
		let order = view_order(&views);
		assert_eq!(order.order.len(), 4, "every view is emitted");
		assert_eq!(
			order.cyclic,
			HashSet::<usize>::from([2, 3]),
			"only the two views that read each other are in the cycle"
		);
		assert_eq!(
			order.behind_cycle,
			HashSet::<usize>::from([0, 1]),
			"the chain feeding the cycle is unorderable without being part of it"
		);
	}

	/// A cycle cannot be ordered, so its members are emitted rather than
	/// dropped or spun on.
	#[test]
	fn a_cycle_is_emitted_last_rather_than_looping() {
		let a = [TableName::from("a")];
		let b = [TableName::from("b")];
		let base = [TableName::from("base")];
		let views = [("a", &b[..]), ("b", &a[..]), ("ok", &base[..])];
		let order = view_order(&views);
		assert_eq!(order.order.len(), 3, "every view is emitted");
		assert_eq!(order.order[0], 2, "the orderable view comes first");
		assert_eq!(order.order[1..], [0, 1], "the cycle keeps its original order");
		assert_eq!(
			order.cyclic,
			HashSet::<usize>::from([0, 1]),
			"the cycle's members are named, and the view that can be ordered is not"
		);
	}

	/// A database at level 4, which holds no other clause, is exported with no
	/// `DEFINE DATABASE` line: the restored database takes the level of the
	/// target. One at level 3 carries its level, and the line names the level
	/// whenever another clause puts it in the dump.
	#[test]
	fn the_dump_carries_a_level_other_than_4() {
		use crate::catalog::{DatabaseCompatibility, DatabaseDefinition};
		let database = |compatibility: DatabaseCompatibility, strict: bool| DatabaseDefinition {
			namespace_id: crate::catalog::NamespaceId(0),
			database_id: crate::catalog::DatabaseId(0),
			name: "test".into(),
			comment: None,
			changefeed: None,
			strict,
			compatibility: crate::val::stored::schema::Unrevisioned(compatibility),
		};
		let line = |def: &DatabaseDefinition| {
			super::define_database_statement_from_definition(def)
				.map(|stmt| surrealdb_types::ToSql::to_sql(&stmt))
		};
		assert_eq!(line(&database(DatabaseCompatibility::LEVEL_4, false)), None);
		assert_eq!(
			line(&database(DatabaseCompatibility::LEVEL_3, false)).as_deref(),
			Some("DEFINE DATABASE OVERWRITE $session.db COMPATIBILITY 3")
		);
		assert_eq!(
			line(&database(DatabaseCompatibility::LEVEL_4, true)).as_deref(),
			Some("DEFINE DATABASE OVERWRITE $session.db STRICT COMPATIBILITY 4")
		);
	}

	/// `ExportUser` preserves `PASSHASH` and `PASSSCRAM` when `include_secrets`
	/// is true, and redacts both to `[REDACTED]` when `include_secrets` is false.
	#[test]
	fn export_user_redacts_secrets_unless_permitted() {
		use surrealdb_types::ToSql;

		use crate::catalog::UserDefinition;
		use crate::catalog::base::Base;
		use crate::iam::ScramCredential;

		let def = UserDefinition {
			name: "alice".into(),
			hash: "$argon2id$v=19$m=19456,t=2,p=1$salt$hash".to_owned(),
			code: String::new(),
			roles: vec!["viewer".to_owned()],
			token_duration: None,
			session_duration: None,
			comment: None,
			base: Base::Db,
			scram: Some(ScramCredential::generate("secret")),
		};
		let stmt = super::define_user_statement_from_definition(super::Base::Db, &def);

		let unredacted = super::ExportUser {
			stmt: stmt.clone(),
			include_secrets: true,
		}
		.to_sql();
		assert!(unredacted.contains("$argon2id$"), "owner export must preserve PASSHASH");
		assert!(!unredacted.contains("[REDACTED]"), "owner export must not redact secrets");

		let redacted = super::ExportUser {
			stmt,
			include_secrets: false,
		}
		.to_sql();
		assert!(
			!redacted.contains("$argon2id$"),
			"non-owner export must not include PASSHASH: {redacted}"
		);
		assert!(
			redacted.contains("PASSHASH '[REDACTED]'"),
			"non-owner export must redact PASSHASH: {redacted}"
		);
		assert!(
			redacted.contains("PASSSCRAM '[REDACTED]'"),
			"non-owner export must redact PASSSCRAM: {redacted}"
		);
	}

	/// `DefineConfig` emits `DEFINE CONFIG OVERWRITE <clause>` without
	/// duplicating `DEFINE CONFIG`'s own prefix.
	#[test]
	fn define_config_emits_single_overwrite_header() {
		use surrealdb_types::ToSql;

		use crate::catalog::{
			ApiConfig, ConfigDefinition, DefaultConfig, GraphQLConfig, GraphQLFunctionsConfig,
			GraphQLIntrospectionConfig, GraphQLTablesConfig, MiddlewareDefinition, Permission,
		};
		use crate::val::{Duration, TableName, Value};

		let cases = [
			(
				ConfigDefinition::Default(DefaultConfig {
					namespace: Some("ns".to_owned()),
					database: Some("db".to_owned()),
				}),
				"DEFINE CONFIG OVERWRITE DEFAULT NAMESPACE ns DATABASE db",
			),
			(
				ConfigDefinition::GraphQL(GraphQLConfig {
					tables: GraphQLTablesConfig::Exclude(vec![TableName::from("audit_log")]),
					functions: GraphQLFunctionsConfig::None,
					depth_limit: None,
					complexity_limit: None,
					introspection: GraphQLIntrospectionConfig::Auto,
				}),
				"DEFINE CONFIG OVERWRITE GRAPHQL TABLES EXCLUDE audit_log FUNCTIONS NONE",
			),
			(
				ConfigDefinition::Api(ApiConfig {
					middleware: vec![MiddlewareDefinition {
						name: "api::timeout".into(),
						args: vec![Value::Duration(Duration::from_secs(1))],
					}],
					permissions: Permission::Full,
				}),
				"DEFINE CONFIG OVERWRITE API MIDDLEWARE api::timeout(1s) PERMISSIONS FULL",
			),
		];

		for (cfg, expected) in cases {
			assert_eq!(super::DefineConfig(&cfg).to_sql(), expected);
		}
	}
}
