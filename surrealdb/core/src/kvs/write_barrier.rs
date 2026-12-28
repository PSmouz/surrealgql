//! The write barrier: a wait until every write transaction that opened, on any node writing the
//! store, before a moment has ended.
//!
//! An index build reads the table through transactions of its own, and a write maintains an index,
//! or queues for its build, only as the snapshot it opened with shows the index. A build therefore
//! reads only once every write transaction whose snapshot predates the commit it builds against —
//! the definition of a new index, or the generation a rebuild installs — has ended: each such write
//! has then committed, and the build's own snapshot holds it, or has not committed at all. A write
//! that opens after that commit sees the index building and queues for it.
//!
//! # One process
//!
//! A datastore counts its write transactions by the epoch they opened in
//! ([`surrealdb_datastore::triggers::LiveWrites`]), each counted in before its snapshot is taken
//! and out once its commit or cancel has returned. A wait reads the epoch and polls until every
//! transaction of that epoch and earlier has ended. On a store the datastore writes alone
//! ([`Transaction::sole_writer`]) that is the whole barrier.
//!
//! # Several nodes
//!
//! On a store other nodes write too, each node answers for its own transactions, through two keys:
//!
//! - `!wb` ([`WriteBarrierKey`]), the newest barrier asked for. A build raises it once its commit
//!   has landed. Only builds write it, never a record write.
//! - `!wa{nd}` ([`WriteBarrierAckKey`]), the newest barrier node `nd` has answered. Only node `nd`
//!   writes it, so no node's writes contend with another's.
//!
//! A node answers a barrier ([`Datastore::answer_write_barrier`]) by reading `!wb`, waiting for its
//! own write transactions older than that read to end, and recording `!wa`. The barrier was raised
//! after the build's commit, and the node read it after that, so every transaction of the node's
//! whose snapshot predates the commit is among those it waited for. A node records its answer to
//! the current barrier when it first registers, which assumes the run has opened no write
//! transaction of its own yet, as a datastore whose maintenance tasks start once it has registered
//! has not, so a node that joins later is never waited for. A node that starts answering only after
//! it registered first withdraws any answer recorded under its id, which covers none of the writes
//! it may have open, and then answers the current barrier as the responder does
//! ([`Datastore::publish_write_barrier_support`]).
//!
//! On a store that fences catalog changes ([`Transaction::fences_catalog_changes`]) a build
//! that reads against a commit stamping its table's catalog version asks no other node: every
//! write of a table's records reads that table's version as a locked read first, so a write
//! whose snapshot predates the stamp either committed before it, and the build, which reads
//! after it, finds the write, or fails its commit. A build of a generation the statement that
//! started it staged, and that reads once that statement's transaction has closed, reads against
//! such a commit: `DEFINE INDEX` and `REBUILD INDEX` stamp the table. It asks no other node only
//! while every other live node's current heartbeat carries the mark of a release with the fence
//! (`!wf{nd}`, [`CatalogFenceHeartbeatKey`]), which a node records beside its barrier mark when
//! its own writes are fenced: a node last refreshed by a release without the fence reads catalog
//! versions plainly, and its writes conflict with no stamp. Every other build, a build that reads
//! inside the transaction that defines its index above all, still raises the barrier.
//!
//! The build waits for every node other than its own whose heartbeat is within
//! [`exclude_after`] to answer, archived or not, and for its own node's transactions
//! directly. A release with the
//! barrier marks each heartbeat it records (`!wh{nd}`, [`WriteBarrierHeartbeatKey`]), so a node
//! whose current heartbeat carries no mark was last refreshed by a release without it. A node whose
//! heartbeat is older is left out: a datastore that answers barriers refuses its own write commits
//! once its heartbeat has lapsed by most of that window
//! ([`surrealdb_datastore::triggers::WriteFence`]), so it cannot commit a write the build missed.
//! The nodes' clocks must agree within the margin between the two, as for every lease between
//! nodes, and a commit admitted before the fence lapsed must land within what is left of it. A live
//! node that has never answered a barrier, or whose heartbeat carries no mark, runs a
//! release without it, and the build then proceeds without waiting, as that release's builds do.
//!
//! # A definition built inside its own transaction
//!
//! A build that reads before its definition commits, inside the transaction that defines the
//! index, cannot wait for the writes older than a commit that has not happened. Its node holds back
//! the writes of the table that open after the build begins waiting, until that transaction ends
//! ([`DefinitionHold`]). Every other node does the same for its own writes: the build's barrier
//! carries an entry (`!wd`, [`WriteBarrierHoldKey`]) naming the definition, written in the
//! transaction that raises the barrier, and a node that answers the barrier holds back its writes
//! of the table that open after its answer begins ([`Datastore::answer_write_barrier`]). The writes
//! that opened before are the ones the answer waits for, so the build, which reads once every node
//! has answered, reads each of them or none of them commits. A node that registers holds back every
//! write of a table such an entry names, whether or not it answers barriers: one that does answers
//! every barrier asked so far without waiting, and one that does not may run under an id whose
//! earlier process recorded an answer a build has already relied on; a task of its own then ends
//! those holds. It reads the entries once its registration has committed, since until then other
//! nodes still read that earlier answer, and a barrier raised meanwhile is one the registration
//! cannot see. That includes an entry an earlier run of the node left under the same id, whose
//! commit may still land ([`Datastore::hold_back_for_open_definitions_once_registered`]).
//!
//! A node learns how the definition ended by polling ([`Datastore::watch_definition_holds`]):
//!
//! - The index is in the committed catalog: the definition committed. The writes held back are
//!   refused as a retryable conflict, and so is every write of the table that opened before, since
//!   none of them can see the index.
//! - The entry is gone and the index is not in the catalog: the definition did not commit, and the
//!   writes held back go on. The defining node removes the entry only once its transaction's commit
//!   can no longer land: at once after a commit, and [`ABANDONED_COMMIT_SETTLE`] after any other
//!   end ([`ForgetHoldRecord`]) or a raise that failed or was dropped ([`ArmedHoldRecord`]), or
//!   once that settle has passed after the node next registers, for the entries its earlier run
//!   left, one that landed late included.
//! - The defining node's heartbeat is older than [`exclude_after`], and carries the mark of a node
//!   that answers barriers (`!wh`), whose write fence refuses its commits once it lapses: no commit
//!   it admitted can land any more, so the catalog decides as above. Its entries go with its row. A
//!   defining node without the mark arms no fence, so its definition ends only with its entry or
//!   its index.
//!
//! A node marks each heartbeat it records as one from a release that holds back its writes so
//! (`!wk{nd}`, [`DefinitionHoldHeartbeatKey`]). A build inside its defining transaction warns
//! while a live node's current heartbeat lacks the mark, and reads without that node's writes held
//! back, as a release without the entry does.

use std::borrow::Cow;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Result, ensure};
use surrealdb_catalog::IndexId;
use surrealdb_datastore::close::{ActionScope, CommitAction, RollbackAction};
use surrealdb_datastore::triggers::{ABANDONED_COMMIT_SETTLE, DefinitionHold, FencedTable};
use surrealdb_kvs::key::Resumable;
use uuid::Uuid;

use crate::catalog::providers::{NodeProvider, TableProvider};
use crate::key::schema::{
	CatalogFenceHeartbeatKey, CatalogFenceHeartbeatPrefix, DefinitionHoldHeartbeatKey,
	DefinitionHoldHeartbeatPrefix, WriteBarrierAckKey, WriteBarrierAckPrefix,
	WriteBarrierHeartbeatKey, WriteBarrierHeartbeatPrefix, WriteBarrierHoldKey,
	WriteBarrierHoldPrefix, WriteBarrierHoldSeqPrefix, WriteBarrierKey, WriteBarrierTargetKey,
	WriteBarrierTargetSeqPrefix,
};
use crate::key::{KVKeyDecode, Key, TypedRange};
use crate::kvs::clock::SystemClock;
use crate::kvs::sequences::Sequences;
use crate::kvs::{
	Datastore, Direction, Transaction, TransactionFactory, TransactionType,
	is_retryable_transaction_conflict,
};

/// How long a datastore that answers write barriers may go without recording a heartbeat before
/// it refuses its own write commits, dated from before the heartbeat read the clock it records.
/// Within [`exclude_after`] it leaves a margin within which the nodes' clocks must
/// agree and a commit admitted before the fence lapsed must land. A heartbeat that takes longer
/// than this to commit lapses the fence: a node whose storage cannot keep its liveness refuses its
/// writes, which is what lets a build leave it out.
pub(crate) const WRITE_FENCE_STALE_AFTER: Duration = Duration::from_secs(30);

/// The longest node membership refresh interval a datastore writing a store other nodes write
/// may run with: its write fence ([`WRITE_FENCE_STALE_AFTER`]) must see at least two heartbeats
/// within its window, or the node would refuse its own writes between healthy heartbeats.
pub(crate) const MAX_SHARED_STORE_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(10);

/// The margin within which the nodes' clocks must agree, as node leases already assume.
pub(crate) const WRITE_BARRIER_CLOCK_MARGIN: Duration = Duration::from_secs(10);

/// How old a node's heartbeat must be before a build stops waiting for its answer, archived or
/// not, on a store whose write commits are bounded by `commit_bound`
/// ([`Transaction::write_commit_bound`]). A node refuses to admit a write commit once its
/// heartbeat is [`WRITE_FENCE_STALE_AFTER`] old; a commit it admitted returns within
/// `commit_bound`, or is abandoned and has landed, or never will, within
/// [`ABANDONED_COMMIT_SETTLE`](surrealdb_datastore::triggers::ABANDONED_COMMIT_SETTLE) more. So
/// this is their sum and [`WRITE_BARRIER_CLOCK_MARGIN`], and no write a node left out of a build's
/// wait admitted can land after it is left out. A node that shuts down drains its writes and
/// answers every barrier before it archives itself ([`Datastore::retire_write_barrier_answer`]),
/// so a clean exit is not waited for.
pub(crate) fn exclude_after(commit_bound: Duration) -> Duration {
	WRITE_FENCE_STALE_AFTER
		+ commit_bound
		+ surrealdb_datastore::triggers::ABANDONED_COMMIT_SETTLE
		+ WRITE_BARRIER_CLOCK_MARGIN
}

/// How long a wait waits for this datastore's write transactions older than it before it fences
/// them: a transaction still open then is refused at commit, so a client holding a write
/// transaction open cannot stall every index build. A commit under way when the wait gives up
/// is waited for.
pub(crate) const WRITE_BARRIER_WAIT: Duration = Duration::from_secs(60);

/// The longest a heartbeat may run on a datastore that answers write barriers, the read of the
/// feature level that follows it included. The fence lapses [`WRITE_FENCE_STALE_AFTER`] after
/// the start of the last heartbeat that committed, and the next one starts at most the larger of
/// the refresh interval and this bound after that start, then commits within this bound again: so
/// two heartbeats in a row, each within its bound, fit in the fence's life, with a margin for
/// scheduling. One that cannot commit in time leaves the node refusing its writes.
pub(crate) const HEARTBEAT_ATTEMPT_BOUND: Duration = Duration::from_secs(14);

/// Two heartbeats in a row, each within [`HEARTBEAT_ATTEMPT_BOUND`] and started at most
/// [`MAX_SHARED_STORE_HEARTBEAT_INTERVAL`] apart, rearm the write fence before it lapses.
const _: () = {
	let interval = MAX_SHARED_STORE_HEARTBEAT_INTERVAL.as_secs();
	let bound = HEARTBEAT_ATTEMPT_BOUND.as_secs();
	let spacing = if interval > bound {
		interval
	} else {
		bound
	};
	assert!(spacing + bound < WRITE_FENCE_STALE_AFTER.as_secs());
};

/// How many of the newest write barriers keep the table they were raised for
/// ([`WriteBarrierTargetKey`]). A node answering barriers further back than this cannot tell which
/// tables they are on, and fences every table if its wait runs its bound.
const KEPT_TARGETS: u64 = 1024;

/// How often a node checks for a barrier to answer.
pub(crate) const WRITE_BARRIER_POLL: Duration = Duration::from_millis(250);

/// How often a wait polls the write transactions it waits for.
const DRAIN_POLL: Duration = Duration::from_millis(10);

/// A wait, begun by [`WriteBarrier::start`], until every write transaction that opened before it
/// began has ended on every live node.
pub(crate) struct WriteBarrier {
	/// The epoch of this datastore's write transactions the wait waits through.
	since: u64,
	/// When the wait began, which bounds how long it waits for this datastore's transactions
	/// ([`WRITE_BARRIER_WAIT`]).
	began: web_time::Instant,
	/// The barrier every other live node must answer, or `None` on a store this datastore writes
	/// alone, or once a live node without the barrier was found.
	asked: Option<u64>,
	/// This node, which the wait answers for directly rather than through its answer.
	node: Uuid,
	/// The table whose index the build builds: the only one whose writes a wait that has run
	/// its bound refuses.
	target: FencedTable,
	/// Counts the wait, on `target`, as running for as long as it lives, for a transaction set
	/// aside while it runs ([`surrealdb_datastore::triggers::LiveWrites::begin_wait`]).
	_running: surrealdb_datastore::factory::WriteWait,
	/// The entry that makes every node answering the barrier hold back the writes of `target`,
	/// for a definition built inside its own transaction ([`HeldDefinition`]), until the defining
	/// transaction takes over its removal ([`Self::take_hold_record`]).
	record: Option<ArmedHoldRecord>,
	/// Whether the wait still asks the nodes that answer whether they hold back their writes for
	/// the definition the barrier carries ([`answers`]): set as a barrier carrying an entry is
	/// raised, whoever then takes the entry over ([`Self::take_hold_record`]), and cleared once a
	/// node that does not has been reported, so each wait reports one once.
	checks_unheld: bool,
}

/// A definition built inside the transaction that defines it: the hold that transaction keeps on
/// this datastore, and the index it defines.
pub(crate) struct HeldDefinition<'a> {
	pub(crate) hold: &'a DefinitionHold,
	pub(crate) ix: IndexId,
}

/// An entry of a definition built inside its own transaction, whose build raised barrier `seq` on
/// node `nd` (`!wd`, [`WriteBarrierHoldKey`]).
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct HoldRecord {
	seq: u64,
	nd: Uuid,
	table: FencedTable,
	ix: IndexId,
}

impl HoldRecord {
	/// An entry of a definition of index `ix` on `table` built on node `nd`, whose build raised
	/// barrier `seq`.
	#[cfg(test)]
	pub(crate) fn for_test(seq: u64, nd: Uuid, table: FencedTable, ix: IndexId) -> Self {
		Self {
			seq,
			nd,
			table,
			ix,
		}
	}

	pub(crate) fn key(&self) -> WriteBarrierHoldKey<'_> {
		let (ns, db, tb) = &self.table;
		WriteBarrierHoldKey {
			seq: self.seq,
			nd: self.nd,
			ns: *ns,
			db: *db,
			tb: Cow::Borrowed(tb),
			ix: self.ix,
		}
	}

	fn decode(key: &[u8]) -> Result<Self> {
		let key = WriteBarrierHoldKey::decode_key(key)?;
		Ok(Self {
			seq: key.seq,
			nd: key.nd,
			table: (key.ns, key.db, key.tb.into_owned()),
			ix: key.ix,
		})
	}
}

/// An entry a raise may have committed ([`raise`]) that nothing else removes yet: dropped while it
/// still holds the entry — with the raise's commit under way or failed, or with the barrier that
/// raised it before the defining transaction takes over its removal
/// ([`WriteBarrier::take_hold_record`]) — it removes the entry once [`ABANDONED_COMMIT_SETTLE`]
/// has passed, when no commit of the raise can land any more ([`forget_hold_record_after`]).
pub(crate) struct ArmedHoldRecord {
	tf: TransactionFactory,
	sequences: Sequences,
	record: Option<HoldRecord>,
}

impl ArmedHoldRecord {
	fn new(tf: &TransactionFactory, sequences: &Sequences, record: HoldRecord) -> Self {
		Self {
			tf: tf.clone(),
			sequences: sequences.clone(),
			record: Some(record),
		}
	}

	/// Remove nothing: the raise's commit did not apply.
	fn disarm(mut self) {
		self.record = None;
	}

	/// The entry, whose removal the caller takes over.
	fn into_record(mut self) -> HoldRecord {
		self.record.take().expect("an armed entry holds its record until taken")
	}
}

impl Drop for ArmedHoldRecord {
	fn drop(&mut self) {
		if let Some(record) = self.record.take() {
			let settle = abandoned_settle(record.nd);
			forget_hold_record_after(self.tf.clone(), self.sequences.clone(), record, settle);
		}
	}
}

/// A hold this datastore keeps for a definition another node builds inside its own transaction,
/// until it learns how the definition ended ([`Datastore::watch_definition_holds`]).
pub(crate) struct RemoteHold {
	record: HoldRecord,
	hold: Arc<DefinitionHold>,
}

/// The holds a datastore keeps for definitions built inside their transactions by other nodes,
/// or by an earlier run of its own node, and whether a task of its own watches them.
#[derive(Default)]
pub(crate) struct KeptHolds {
	kept: Vec<RemoteHold>,
	/// Whether a task of its own ends these holds ([`watch_holds_of_a_node_without_answers`]),
	/// as a datastore that answers no write barrier needs: the task clears it as it stops.
	watched: bool,
}

/// [`KeptHolds`], shared with the tasks that end them ([`watch_holds_of_a_node_without_answers`],
/// [`settle_earlier_run_hold`]), which keep only a weak handle: once the datastore is gone, no
/// write is held back any more.
pub(crate) type RemoteHolds = Arc<parking_lot::Mutex<KeptHolds>>;

impl WriteBarrier {
	/// Begin a wait for the write transactions that opened before now. On a store other nodes
	/// write too, this raises the barrier every live node must answer, unless the build reads
	/// against a commit that stamped its table's catalog version (`stamped`) on a store that
	/// fences catalog changes ([`Transaction::fences_catalog_changes`]): the wait is then for
	/// this datastore's own transactions alone (see the module documentation).
	///
	/// A build that reads before its definition commits, inside the transaction that defines the
	/// index, passes that definition as `held`. Its transaction's hold begins with the wait: the
	/// writes of the table that open after it cannot see the index, and are held back until the
	/// transaction ends ([`surrealdb_datastore::triggers::DefinitionHold`]). The barrier carries
	/// the definition to every other node, which holds back its own such writes from its answer on
	/// ([`Self::take_hold_record`]).
	pub(crate) async fn start(
		tf: &TransactionFactory,
		sequences: &Sequences,
		node: Uuid,
		target: FencedTable,
		held: Option<HeldDefinition<'_>>,
		stamped: bool,
	) -> Result<Self> {
		// Counted before the epoch is read, so a transaction set aside after that read sees it.
		let running = tf.begin_write_wait(Some(std::slice::from_ref(&target)));
		let since = tf.live_writes().advance_holding(held.as_ref().map(|held| held.hold));
		let tx = tf.transaction(TransactionType::Read, sequences.clone()).await?;
		let local_only = if tx.sole_writer() {
			true
		} else if stamped && tx.fences_catalog_changes() {
			catch!(tx, every_live_node_fences(&tx, node).await)
		} else {
			false
		};
		tx.cancel().await?;
		let (asked, record) = if local_only {
			(None, None)
		} else {
			let held = held.map(|held| (node, held.ix));
			let (asked, record) = raise(tf, sequences, &target, held).await?;
			(Some(asked), record)
		};
		Ok(Self {
			since,
			began: web_time::Instant::now(),
			asked,
			node,
			target,
			_running: running,
			checks_unheld: record.is_some(),
			record,
		})
	}

	/// The entry that makes every node answering this barrier hold back the writes of its table,
	/// for a definition built inside its own transaction, for the defining transaction to remove
	/// as it ends ([`ForgetHoldRecord`]). `None` for every other build, on a store this datastore
	/// writes alone, and once taken. An entry not taken is removed once the barrier is dropped
	/// ([`ArmedHoldRecord`]).
	pub(crate) fn take_hold_record(&mut self) -> Option<HoldRecord> {
		self.record.take().map(ArmedHoldRecord::into_record)
	}

	/// Whether the wait still asks the nodes that answer whether they hold back their writes for
	/// the definition the barrier carries ([`Self::checks_unheld`]).
	#[cfg(test)]
	pub(crate) fn checks_unheld(&self) -> bool {
		self.checks_unheld
	}

	/// Whether the wait is over: every write transaction of this datastore that opened before it
	/// began has ended, and every other live node has answered its barrier. A caller polls this,
	/// sleeping [`Self::poll`] between calls.
	pub(crate) async fn done(
		&mut self,
		tf: &TransactionFactory,
		sequences: &Sequences,
	) -> Result<bool> {
		if !local_writes_settled(
			tf.live_writes(),
			self.since,
			self.began,
			self.node,
			Some(std::slice::from_ref(&self.target)),
		) {
			return Ok(false);
		}
		let Some(asked) = self.asked else {
			return Ok(true);
		};
		// The nodes that answer are asked whether they hold back their writes for the definition
		// the barrier carries, until one that does not has been reported: one may register while
		// the wait runs.
		let tx = tf.transaction(TransactionType::Read, sequences.clone()).await?;
		let (answered, unheld) =
			catch!(tx, answers(&tx, self.node, asked, self.checks_unheld).await);
		tx.cancel().await?;
		if let Some(nd) = unheld {
			self.checks_unheld = false;
			warn!(
				target: "surrealdb::core::kvs::write_barrier",
				node = %nd,
				table = %self.target.2,
				"a live node runs a release that does not hold back its writes for an index built \
				 inside its defining transaction, so the build may miss a write that node makes to \
				 the table before that transaction ends"
			);
		}
		match answered {
			Answers::All => Ok(true),
			Answers::Pending => Ok(false),
			Answers::Unsupported(nd) => {
				warn!(
					target: "surrealdb::core::kvs::write_barrier",
					node = %nd,
					"a live node runs a release without the write barrier, so an index build reads \
					 without waiting for the write transactions older than its commit"
				);
				self.asked = None;
				Ok(true)
			}
		}
	}

	/// How long a caller sleeps between polls of [`Self::done`].
	pub(crate) fn poll(&self) -> Duration {
		match self.asked {
			Some(_) => WRITE_BARRIER_POLL,
			None => DRAIN_POLL,
		}
	}
}

/// Whether every write transaction of this datastore counted into `since` or an earlier epoch has
/// ended, or, once the wait that began at `began` has run [`WRITE_BARRIER_WAIT`], has been fenced
/// and has no commit under way.
fn local_writes_settled(
	live: &surrealdb_datastore::triggers::LiveWrites,
	since: u64,
	began: web_time::Instant,
	node: Uuid,
	targets: Option<&[FencedTable]>,
) -> bool {
	// An earlier wait on the same tables that ran its bound has fenced the epochs it covered, so
	// their transactions hold this one up no longer either.
	if live.ended_since_for(since, targets) {
		return true;
	}
	if began.elapsed() < wait_bound(node) {
		return false;
	}
	// Only the writes of the tables the wait is on are refused; one that cannot tell which
	// tables those are refuses them all.
	match targets {
		Some(targets) => live.fence_tables_through(since, targets),
		None => live.fence_through(since),
	}
	live.commits_settled(since)
}

/// [`WRITE_BARRIER_WAIT`], or a test's shorter bound for `node`.
fn wait_bound(#[allow(unused_variables)] node: Uuid) -> Duration {
	#[cfg(test)]
	if let Some(bound) = test_wait::bound(node) {
		return bound;
	}
	WRITE_BARRIER_WAIT
}

/// How the other live nodes stand with a barrier.
enum Answers {
	/// Every one has answered it.
	All,
	/// One has not answered it yet.
	Pending,
	/// One has never answered a barrier, so it runs a release without them.
	Unsupported(Uuid),
}

/// Whether every live node other than `node` last recorded its heartbeat as a release whose writes
/// the store fences against a later change to their table's catalog (`!wf`,
/// [`CatalogFenceHeartbeatKey`]). A node whose heartbeat is older than
/// [`exclude_after`] is left out, as a build's wait leaves it out ([`answers`]).
async fn every_live_node_fences(tx: &Transaction, node: Uuid) -> Result<bool> {
	let now = SystemClock::new().now();
	let excluded_before = now - exclude_after(tx.write_commit_bound());
	let mut marks = std::collections::HashMap::new();
	for (key, value) in tx.scan(CatalogFenceHeartbeatPrefix {}.range()?, u32::MAX, 0, None).await? {
		marks.insert(CatalogFenceHeartbeatKey::decode_key(&key)?.nd, value);
	}
	for nd in tx.all_nodes().await?.iter() {
		if nd.id == node || nd.heartbeat < excluded_before {
			continue;
		}
		// A node last refreshed by a release without the fence reads catalog versions plainly.
		if marks.get(&nd.id) != Some(&nd.heartbeat.value) {
			return Ok(false);
		}
	}
	Ok(true)
}

/// The keys naming the tables of the write barriers from `first` to `last` (`!wt`).
fn target_span(first: u64, last: u64) -> Result<TypedRange<()>> {
	Ok(WriteBarrierTargetSeqPrefix {
		seq: first,
	}
	.range()?
	.resume_after(
		WriteBarrierTargetSeqPrefix {
			seq: last,
		}
		.range()?
		.end()
		.as_slice(),
		Direction::Backward,
	))
}

/// How the live nodes other than `node` stand with barrier `asked`, and, with `holds`, one of
/// them whose current heartbeat lacks the mark of a release that holds back its writes for a
/// definition another node builds inside its transaction (`!wk`, [`DefinitionHoldHeartbeatKey`]),
/// if there is one. A node whose heartbeat is older than [`exclude_after`] is left out.
async fn answers(
	tx: &Transaction,
	node: Uuid,
	asked: u64,
	holds: bool,
) -> Result<(Answers, Option<Uuid>)> {
	let now = SystemClock::new().now();
	let excluded_before = now - exclude_after(tx.write_commit_bound());
	let mut acks = std::collections::HashMap::new();
	for (key, value) in tx.scan(WriteBarrierAckPrefix {}.range()?, u32::MAX, 0, None).await? {
		acks.insert(WriteBarrierAckKey::decode_key(&key)?.nd, value);
	}
	let mut beats = std::collections::HashMap::new();
	for (key, value) in tx.scan(WriteBarrierHeartbeatPrefix {}.range()?, u32::MAX, 0, None).await? {
		beats.insert(WriteBarrierHeartbeatKey::decode_key(&key)?.nd, value);
	}
	let mut kept = std::collections::HashMap::new();
	if holds {
		for (key, value) in
			tx.scan(DefinitionHoldHeartbeatPrefix {}.range()?, u32::MAX, 0, None).await?
		{
			kept.insert(DefinitionHoldHeartbeatKey::decode_key(&key)?.nd, value);
		}
	}
	let mut pending = false;
	let mut unheld = None;
	for nd in tx.all_nodes().await?.iter() {
		if nd.id == node || nd.heartbeat < excluded_before {
			continue;
		}
		// A node last refreshed by a release without the barrier answers none.
		if beats.get(&nd.id) != Some(&nd.heartbeat.value) {
			return Ok((Answers::Unsupported(nd.id), unheld));
		}
		if holds && unheld.is_none() && kept.get(&nd.id) != Some(&nd.heartbeat.value) {
			unheld = Some(nd.id);
		}
		match acks.get(&nd.id) {
			None => return Ok((Answers::Unsupported(nd.id), unheld)),
			Some(ack) if *ack < asked => pending = true,
			Some(_) => {}
		}
	}
	Ok((
		if pending {
			Answers::Pending
		} else {
			Answers::All
		},
		unheld,
	))
}

/// A live node other than `node` whose current heartbeat lacks the mark of a release that holds
/// back its writes for a definition built inside another node's transaction, as a build inside
/// its defining transaction finds it ([`answers`]).
#[cfg(test)]
pub(crate) async fn unheld_node_for_test(tx: &Transaction, node: Uuid) -> Result<Option<Uuid>> {
	Ok(answers(tx, node, 0, true).await?.1)
}

/// Raise `!wb` to a barrier of this build's own, past every barrier asked before this call, and
/// answer it.
///
/// Every raise takes a barrier no other build shares, so this node's answer to a barrier only
/// its own builds raised is known to pass no transaction a build elsewhere waits for
/// ([`surrealdb_datastore::triggers::LiveWrites::answers_only_own`]).
///
/// With `held`, the node and index of a definition built inside its own transaction, it records
/// the entry that makes every node answering the barrier hold back the writes of `target`, in the
/// same transaction, so a node that reads the barrier reads the entry too. The entry is armed for
/// removal before the commit is handed to the storage engine ([`ArmedHoldRecord`]): a commit that
/// fails other than as a retryable conflict, or that is dropped while under way, may still land,
/// so its entry is removed once [`ABANDONED_COMMIT_SETTLE`] has passed; the raise fails, and so
/// does its build.
///
/// The raise compares `!wb` with the value it read, so it lands only if no other barrier was
/// raised since that read: a late commit of a raise always takes the barrier just past the one
/// current when it lands.
async fn raise(
	tf: &TransactionFactory,
	sequences: &Sequences,
	target: &FencedTable,
	held: Option<(Uuid, IndexId)>,
) -> Result<(u64, Option<ArmedHoldRecord>)> {
	// Held until the barrier is recorded as this datastore's own, so no answer reads it first.
	let _raising = tf.live_writes().lock_raises().await;
	loop {
		let tx = tf.transaction(TransactionType::Write, sequences.clone()).await?;
		let current = catch!(tx, tx.get_key(&WriteBarrierKey {}, None).await);
		let next = current.unwrap_or(0).saturating_add(1);
		catch!(tx, tx.put_compare_key(&WriteBarrierKey {}, &next, current.as_ref()).await);
		// The barrier names the table it is raised for, beside a bounded run of the newest ones.
		let (ns, db, tb) = target;
		catch!(
			tx,
			tx.set_key(
				&WriteBarrierTargetKey {
					seq: next,
					ns: *ns,
					db: *db,
					tb: std::borrow::Cow::Borrowed(tb),
				},
				&()
			)
			.await
		);
		let record = held.map(|(nd, ix)| HoldRecord {
			seq: next,
			nd,
			table: target.clone(),
			ix,
		});
		if let Some(record) = &record {
			catch!(tx, tx.set_key(&record.key(), &()).await);
		}
		if let Some(pruned) = next.checked_sub(KEPT_TARGETS) {
			catch!(
				tx,
				tx.delr(
					WriteBarrierTargetSeqPrefix {
						seq: pruned,
					}
					.range()?
				)
				.await
			);
		}
		// Armed before the commit is handed over: a commit that failed other than as a retryable
		// conflict, or whose future is dropped while it is under way, may still land, and the
		// build that raised it ends without registering its removal.
		let armed = record.map(|record| ArmedHoldRecord::new(tf, sequences, record));
		let committed = tx.commit().await;
		#[cfg(test)]
		if let Some(record) = armed.as_ref().and_then(|armed| armed.record.as_ref()) {
			test_wait::after_raise_commits(record.nd).await;
		}
		match committed {
			Ok(()) => {
				tf.live_writes().note_own_barrier(next);
				return Ok((next, armed));
			}
			Err(err) if is_retryable_transaction_conflict(&err) => {
				if let Some(armed) = armed {
					armed.disarm();
				}
				continue;
			}
			Err(err) => return Err(err),
		}
	}
}

impl Datastore {
	/// Refuse a node membership refresh `interval` the write fence cannot run with: above
	/// [`MAX_SHARED_STORE_HEARTBEAT_INTERVAL`], on a store other nodes write. A store this
	/// datastore writes alone takes no fence, and a read-only datastore arms none, so any interval
	/// serves them.
	pub(crate) async fn check_heartbeat_interval(&self, interval: Duration) -> Result<()> {
		// A read-only datastore commits no writes, and arms no fence.
		if interval <= MAX_SHARED_STORE_HEARTBEAT_INTERVAL || self.is_read_only() {
			return Ok(());
		}
		let tx = self.transaction(TransactionType::Read).await?;
		let sole_writer = tx.sole_writer();
		tx.cancel().await?;
		ensure!(
			sole_writer,
			"the node membership refresh interval is {interval:?}, but on a store other nodes \
			 write it can be at most {MAX_SHARED_STORE_HEARTBEAT_INTERVAL:?}: a node refuses its own \
			 writes once {WRITE_FENCE_STALE_AFTER:?} pass without a heartbeat"
		);
		Ok(())
	}

	/// Answer write barriers from now on: arm the write fence, which refuses this datastore's
	/// write commits once its heartbeat lapses, and record with each heartbeat, and as this node
	/// registers, that it answers them ([`Self::advertises_write_barrier`]). Called as the task
	/// that answers them starts. A datastore that never calls it records nothing, and every build
	/// takes it for a node that predates the barrier, reading without waiting for it.
	pub(crate) fn begin_answering_write_barriers(&self) {
		self.transaction_factory()
			.write_fence()
			.heartbeat(web_time::Instant::now(), WRITE_FENCE_STALE_AFTER);
		self.answers_write_barriers.store(true, std::sync::atomic::Ordering::SeqCst);
	}

	/// Record, before this registered node serves writes, that it answers write barriers: start
	/// answering them ([`Self::begin_answering_write_barriers`]), answer the current one as the
	/// responder does ([`Self::answer_write_barrier`]) — once this node's write transactions older
	/// than it have ended, where one has been raised — and record
	/// a heartbeat marked as one from a node that answers them. Until both are recorded, a build
	/// elsewhere takes this node for one that predates the barrier, and would read past a write it
	/// holds open. A read-only datastore, or a build without `maintenance-tasks`, whose node
	/// answers no barrier, records nothing more.
	///
	/// An answer recorded under this node's id before then — by an earlier process of it, which
	/// may have answered every barrier there will be as it shut down — covers none of this
	/// datastore's writes, which may have opened since it registered. So it first withdraws that
	/// answer, recording one that covers no barrier, barrier 0: the answer it then makes waits,
	/// for every barrier asked so far, for the writes it has open, and takes the holds of those
	/// barriers. A barrier asked later is answered as any other is. The answer is recorded rather
	/// than removed: a node whose current heartbeat carries the mark of a node that answers
	/// barriers, as a concurrent publish may record, but that has no answer, is taken for a node
	/// without the barrier, which no build waits for ([`answers`]).
	///
	/// A shutdown that cancels the answer's wait records no heartbeat mark: the node then never
	/// claims barrier support it has not finished taking up.
	///
	/// Before it answers, it holds back, from now on, its writes of every table a definition
	/// another node builds inside its transaction names (`!wd`), whose holds an answer made since
	/// this node registered without taking them would cover
	/// ([`Self::hold_back_for_open_definitions_once_registered`]). Its writes that opened before
	/// are the ones the answer waits for.
	pub(crate) async fn publish_write_barrier_support(&self) -> Result<()> {
		if self.is_read_only() || !cfg!(feature = "maintenance-tasks") {
			return Ok(());
		}
		self.withdraw_write_barrier_answer().await?;
		self.begin_answering_write_barriers();
		self.hold_back_for_every_open_definition().await?;
		self.answer_write_barrier(&self.shutdown).await?;
		if self.shutdown.is_cancelled() {
			return Ok(());
		}
		self.update_node().await
	}

	/// Record that this node has answered no write barrier, before it starts answering them
	/// ([`Self::publish_write_barrier_support`]). A build elsewhere waits for a node that answers
	/// barriers until its answer covers the build's, and takes one that does not yet for a node
	/// without the barrier, as it did before.
	async fn withdraw_write_barrier_answer(&self) -> Result<()> {
		let tx = self.transaction(TransactionType::Write).await?;
		catch!(
			tx,
			tx.set_key(
				&WriteBarrierAckKey {
					nd: self.id(),
				},
				&0u64
			)
			.await
		);
		tx.commit().await
	}

	/// Hold back, from now on, this datastore's writes of every table a definition another node
	/// builds inside its transaction names (`!wd`), once this node's registration has committed,
	/// whether or not it answers write barriers. A node
	/// that answers them answers every barrier asked so far without waiting; one that answers none
	/// may run under an id whose earlier process recorded an answer, which a build that has read
	/// already took as covering this node's writes. A read-only datastore commits no writes, and
	/// holds none back.
	///
	/// Read in a transaction that begins after the registration committed, not in the
	/// registration's own: until that commit, other nodes still read the answer and heartbeat mark
	/// an earlier process recorded under this id, so a build that raised its barrier while the
	/// registration was open may have taken that answer as covering this node, and its entry is
	/// one the registration's snapshot cannot see. A barrier raised after the commit is answered
	/// as this node's answer, or its unmarked heartbeat, then says.
	///
	/// The first registration of this run that gets this far also takes over, in the same read,
	/// the entries an earlier run of this node left ([`Self::adopt_hold_records_of_earlier_runs`]),
	/// and records the barrier it read as the one this run registered at
	/// ([`Datastore::registered_at_barrier`]). A registration whose read fails records nothing, so
	/// the one attempted again reads again.
	///
	/// A datastore that answers no barrier watches no hold as it answers, so a task of its own
	/// ends every hold it keeps, these and any it kept from before a restart in place
	/// ([`watch_holds_of_a_node_without_answers`]).
	pub(crate) async fn hold_back_for_open_definitions_once_registered(&self) -> Result<()> {
		use std::sync::atomic::Ordering;
		let first = self.registered_at_barrier.load(Ordering::SeqCst) == u64::MAX;
		if self.is_read_only() && !first {
			return Ok(());
		}
		let live = self.transaction_factory().live_writes();
		// A first registration reads while no raise through this datastore is between its commit
		// and its record as this run's own, so an entry of this node's id is this run's only from
		// its first barrier on: a run may raise barriers before its registration completes, as
		// one whose maintenance tasks start before it registers, or whose registration is
		// attempted again.
		let raising = if first {
			Some(live.lock_raises().await)
		} else {
			None
		};
		let first_own = live.first_own_barrier();
		let tx = self.transaction(TransactionType::Read).await?;
		let read = async {
			// Read with the entries, which are written with the barrier they carry, so every entry
			// read here is of a barrier no newer than this one.
			let registered = if first {
				Some(tx.get_key(&WriteBarrierKey {}, None).await?.unwrap_or(0))
			} else {
				None
			};
			let mut others = Vec::new();
			let mut own = Vec::new();
			for key in tx.keys(WriteBarrierHoldPrefix {}.range()?, u32::MAX, 0, None).await? {
				let record = HoldRecord::decode(&key)?;
				if record.nd != self.id() {
					others.push(record);
				} else if first && first_own.is_none_or(|own| record.seq < own) {
					own.push(record);
				}
			}
			Ok::<_, anyhow::Error>((registered, others, own))
		}
		.await;
		let (registered, others, own) = catch!(tx, read);
		tx.cancel().await?;
		drop(raising);
		if let Some(registered) = registered {
			self.adopt_hold_records_of_earlier_runs(registered, own);
		}
		if !self.is_read_only() && !others.is_empty() {
			// Every write of the table this node opens from now on is held back.
			self.begin_definition_holds(others);
		}
		if !self.advertises_write_barrier() {
			self.watch_holds_without_answers();
		}
		Ok(())
	}

	/// End every hold this datastore keeps for a definition another node builds inside its
	/// transaction, as a shutdown does once its write fence refuses every commit of this node.
	/// Each ends as one whose definition committed, which refuses the writes it held back at once
	/// rather than at the end of their wait: none of them could commit any more, and a refusal
	/// never lets through a write that may lack the index. A watch of the holds finds none left,
	/// and stops.
	pub(crate) fn end_definition_holds_for_shutdown(&self) {
		let ending: Vec<_> =
			self.remote_holds.lock().kept.drain(..).map(|kept| kept.hold).collect();
		let live = self.transaction_factory().live_writes();
		for hold in ending {
			live.end_hold_as(&hold, true);
		}
	}

	/// Start the task that ends the holds this datastore keeps, while it answers no write barrier
	/// ([`watch_holds_of_a_node_without_answers`]), unless one runs or no hold is kept.
	pub(crate) fn watch_holds_without_answers(&self) {
		{
			let mut kept = self.remote_holds.lock();
			if kept.kept.is_empty() || kept.watched {
				return;
			}
			kept.watched = true;
		}
		watch_holds_of_a_node_without_answers(
			self.transaction_factory().clone(),
			self.sequences().clone(),
			Arc::downgrade(&self.remote_holds),
		);
	}

	/// Hold back, from now on, this datastore's writes of every table a definition another node
	/// builds inside its transaction names (`!wd`), for each one whose hold is not already kept.
	async fn hold_back_for_every_open_definition(&self) -> Result<()> {
		let tx = self.transaction(TransactionType::Read).await?;
		let records = catch!(tx, self.hold_records_of_others(&tx, None).await);
		tx.cancel().await?;
		if !records.is_empty() {
			self.begin_definition_holds(records);
		}
		Ok(())
	}

	/// Whether this node records that it answers write barriers: one that answers them
	/// ([`Self::begin_answering_write_barriers`]), or a read-only one, which commits no writes
	/// and so answers every barrier there will be.
	pub(crate) fn advertises_write_barrier(&self) -> bool {
		self.is_read_only() || self.answers_write_barriers.load(std::sync::atomic::Ordering::SeqCst)
	}

	/// Record, in `txn`, this node's answer to the current write barrier, as it registers. The
	/// first registration of this run answers every barrier asked so far, which assumes the run
	/// has opened no write transaction of its own yet, as a datastore whose maintenance tasks start
	/// once it has registered has not. A later one, or the first attempted again once its
	/// commit has landed ([`Datastore::registration_answered`]), may come while this run's write
	/// transactions are open, so it leaves the answer it finds for the responder to move on once
	/// they have ended ([`Self::answer_write_barrier`]), and records an answer of 0, which covers
	/// no barrier, where it finds none. A read-only datastore commits no writes, so it answers
	/// every barrier there will be. Once the registration has committed, it holds back this node's
	/// writes for the definitions those barriers carry
	/// ([`Self::hold_back_for_open_definitions_once_registered`]).
	pub(crate) async fn register_write_barrier_answer(&self, txn: &Transaction) -> Result<()> {
		let key = WriteBarrierAckKey {
			nd: self.id(),
		};
		let answer = if self.is_read_only() {
			u64::MAX
		} else if !self.registration_answered.load(std::sync::atomic::Ordering::SeqCst) {
			txn.get_key(&WriteBarrierKey {}, None).await?.unwrap_or(0)
		} else if txn.get_key(&key, None).await?.is_some() {
			return Ok(());
		} else {
			0
		};
		txn.set_key(&key, &answer).await
	}

	/// Answer every write barrier there will be, as a node shutting down does once its writes
	/// have drained and its write fence refuses any more: no build waits for it from then on.
	pub(crate) async fn retire_write_barrier_answer(&self) -> Result<()> {
		let tx = self.transaction(TransactionType::Write).await?;
		// The fence already refuses this node's writes; this one records that none are left.
		tx.exempt_from_write_fence();
		catch!(
			tx,
			tx.set_key(
				&WriteBarrierAckKey {
					nd: self.id(),
				},
				&u64::MAX
			)
			.await
		);
		tx.commit().await
	}

	/// Answer the newest write barrier, if this node has not, or record an answer again where this
	/// node's is missing: wait until every write transaction this datastore opened before reading
	/// the barrier has ended, then record the answer. Where no barrier has been raised the answer
	/// is 0, which covers none, and is recorded without a wait. Answers whether it recorded one.
	///
	/// Each barrier the answer covers that names a definition another node builds inside its
	/// transaction (`!wd`) makes this datastore hold back its writes of that table that open after
	/// the answer begins, until it learns how the definition ended. Each call first ends the holds
	/// whose definitions have ended ([`Self::watch_definition_holds`]).
	pub(crate) async fn answer_write_barrier(
		&self,
		canceller: &tokio_util::sync::CancellationToken,
	) -> Result<bool> {
		if let Err(err) = self.watch_definition_holds().await {
			warn!(
				target: "surrealdb::core::kvs::write_barrier",
				error = %err,
				"could not learn how the index definitions holding back this node's writes ended"
			);
		}
		let live = self.transaction_factory().live_writes();
		// Read, and judged, while no raise through this datastore is between its commit and its
		// record as this datastore's own.
		let raises = live.lock_raises().await;
		let tx = self.transaction(TransactionType::Read).await?;
		let asked = catch!(tx, tx.get_key(&WriteBarrierKey {}, None).await);
		let answered = catch!(
			tx,
			tx.get_key(
				&WriteBarrierAckKey {
					nd: self.id(),
				},
				None
			)
			.await
		);
		// Read with the barrier, which was raised in the transaction that wrote them, and only
		// when there is a barrier to answer.
		let unanswered = match (asked, answered) {
			(Some(asked), Some(answered)) => answered < asked,
			(None, Some(_)) => false,
			(_, None) => true,
		};
		let (records, target_keys) = if let (true, Some(last)) = (unanswered, asked) {
			let first = answered.map_or(0, |answered| answered.saturating_add(1));
			let records = catch!(tx, self.hold_records_of_others(&tx, Some((first, last))).await);
			// The targets of `(answered, asked]`, one key per barrier, in order, written with
			// them.
			let target_keys = match answered {
				Some(answered) if last.saturating_sub(answered) <= KEPT_TARGETS => {
					let covered = catch!(tx, target_span(first, last));
					Some(catch!(
						tx,
						tx.keys(covered, u32::try_from(KEPT_TARGETS).unwrap_or(u32::MAX), 0, None)
							.await
					))
				}
				_ => None,
			};
			(records, target_keys)
		} else {
			(Vec::new(), None)
		};
		tx.cancel().await?;
		// A node whose answer is gone — removed with its row while it kept running — answers
		// again, or every build would take it for a node without the barrier.
		let asked = match (asked, answered) {
			(Some(asked), Some(answered)) if answered >= asked => return Ok(false),
			(None, Some(_)) => return Ok(false),
			(asked, _) => asked.unwrap_or(0),
		};
		// An answer to barriers only this node's builds raised passes no transaction a build
		// elsewhere waits for: each of those builds waits for this node's transactions directly.
		// Nor does the first answer of a node when no barrier has been asked (`asked` is zero):
		// no build is waiting for it. Any other answer is a wait that may pass a transaction set
		// aside for its own build, and is counted as running from before it reads the epoch.
		let only_own =
			asked == 0 || answered.is_some_and(|answered| live.answers_only_own(answered, asked));
		let own = match answered {
			Some(answered) => live.own_barriers_covered(answered, asked),
			None => std::collections::BTreeSet::new(),
		};
		drop(raises);
		// The tables the barriers this answer covers were raised for, and those of the ones other
		// nodes' builds raised; every table where one of them is no longer kept, or the answer
		// covers more than are kept.
		let (targets, others) = match (answered, target_keys) {
			(Some(answered), Some(keys)) => {
				let mut seen = std::collections::BTreeSet::new();
				let mut tables: Vec<FencedTable> = Vec::new();
				let mut others: Vec<FencedTable> = Vec::new();
				for key in keys {
					let key = WriteBarrierTargetKey::decode_key(&key)?;
					if key.seq > answered && key.seq <= asked {
						seen.insert(key.seq);
						let table = (key.ns, key.db, key.tb.into_owned());
						if !own.contains(&key.seq) && !others.contains(&table) {
							others.push(table.clone());
						}
						if !tables.contains(&table) {
							tables.push(table);
						}
					}
				}
				(seen.len() as u64 == asked.saturating_sub(answered)).then_some((tables, others))
			}
			_ => None,
		}
		.unzip();
		// An answer of 0 covers no barrier: none has been raised, and every barrier a build raises
		// is past 0, so no build waits on it. It records only that this node answers barriers, as
		// registering does ([`Self::register_write_barrier_answer`]), and waits for nothing: a
		// drain here would hold the answer up behind this node's open write transactions, and fence
		// every one still open once it ran its bound, for a barrier no build raised.
		let covers_barrier = asked > 0;
		// On the tables of the barriers other nodes' builds raised, the builds it lets read: this
		// node's own builds wait for its transactions themselves, through waits of their own on
		// their tables ([`WriteBarrier::start`]). On every table where those tables are unknown.
		let _running = (covers_barrier && !only_own)
			.then(|| self.transaction_factory().begin_write_wait(others.as_deref()));
		if covers_barrier {
			// Begun with the epoch the answer waits through: every write of their tables counted
			// in after it is held back, and every one counted in before is waited for. An answer
			// of 0 covers no barrier, and so no entry.
			let since = self.begin_definition_holds(records);
			let began = web_time::Instant::now();
			while !local_writes_settled(live, since, began, self.id(), targets.as_deref()) {
				if canceller.is_cancelled() {
					return Ok(false);
				}
				common::time::sleep(DRAIN_POLL).await;
			}
		}
		let tx = self.transaction(TransactionType::Write).await?;
		catch!(
			tx,
			tx.set_key(
				&WriteBarrierAckKey {
					nd: self.id(),
				},
				&asked
			)
			.await
		);
		tx.commit().await?;
		live.forget_own_barriers_through(asked);
		Ok(true)
	}
}

impl Datastore {
	/// The entries of definitions other nodes build inside their transactions (`!wd`), read in
	/// `tx`: of every barrier, or of those from the first of `seqs` to the last.
	async fn hold_records_of_others(
		&self,
		tx: &Transaction,
		seqs: Option<(u64, u64)>,
	) -> Result<Vec<HoldRecord>> {
		let (first, last) = seqs.unwrap_or((0, u64::MAX));
		let mut records = hold_records_between(tx, first, last).await?;
		records.retain(|record| record.nd != self.id());
		Ok(records)
	}

	/// Hold back this datastore's writes of each table `records` names, for the definition each
	/// names, unless a hold for it is already kept, from the epoch this moves from, which it
	/// answers ([`surrealdb_datastore::triggers::LiveWrites::advance_holding_each`]): every write
	/// of their tables counted in after it is held back.
	///
	/// Each hold is begun before another caller can find it kept, so a caller that finds it
	/// kept, and moves the epoch on after, finds it holding back every write counted in after its
	/// own epoch.
	fn begin_definition_holds(&self, records: Vec<HoldRecord>) -> u64 {
		let live = self.transaction_factory().live_writes();
		let mut kept = self.remote_holds.lock();
		let mut begun = Vec::new();
		for record in records {
			if kept.kept.iter().any(|kept| kept.record == record) {
				continue;
			}
			let hold = live.hold_for_another_node(record.table.clone());
			begun.push(Arc::clone(&hold));
			kept.kept.push(RemoteHold {
				record,
				hold,
			});
		}
		live.advance_holding_each(&begun)
	}

	/// End each hold this datastore keeps for a definition another node builds inside its
	/// transaction whose definition has ended, read in a transaction of its own:
	///
	/// - The index is in the committed catalog: it committed, and the hold ends as one whose
	///   definition committed, refusing the writes it held back.
	/// - Its entry is gone, or the defining node's heartbeat is older than [`exclude_after`], and
	///   the index is not in the catalog: no commit of it can land any more, and the writes the
	///   hold held back go on.
	///
	/// Costs nothing while no such hold is kept.
	pub(crate) async fn watch_definition_holds(&self) -> Result<()> {
		end_ended_definition_holds(self.transaction_factory(), self.sequences(), &self.remote_holds)
			.await
	}

	/// Remove, in `txn`, the entries node `nd` left of the definitions it built inside their
	/// transactions (`!wd`), as its row is removed.
	pub(crate) async fn clear_hold_records_of(&self, txn: &Transaction, nd: Uuid) -> Result<()> {
		for key in txn.keys(WriteBarrierHoldPrefix {}.range()?, u32::MAX, 0, None).await? {
			if HoldRecord::decode(&key)?.nd == nd {
				txn.del(Key::from(key.as_slice())).await?;
			}
		}
		Ok(())
	}

	/// Take over, as this run first registers its node, `own`: the entries an earlier run of this
	/// node left of the definitions it built inside their transactions (`!wd`), read once the
	/// registration committed, with the newest barrier then, `registered`
	/// ([`Self::hold_back_for_open_definitions_once_registered`]). Each is of a barrier older than
	/// the first this run raised, if it has raised one, so none of them is its own. A later
	/// registration of this run takes over nothing.
	///
	/// An earlier run's commit whose outcome was unknown may still land, so this node holds back
	/// its own writes of each such table, as for another node's definition, until
	/// [`ABANDONED_COMMIT_SETTLE`] has passed, when no such commit can land any more: the catalog
	/// then decides how the hold ends, and the entry is removed ([`settle_earlier_run_hold`]). A
	/// watch that learns the end sooner ends it sooner ([`Self::watch_definition_holds`]).
	///
	/// A raise of the earlier run whose commit lands only after that read leaves an entry no read
	/// here finds, and which no task of that run removes; once the same settle has passed, the
	/// entry is removed ([`remove_late_earlier_run_record`]).
	///
	/// A read-only datastore commits no writes, so it holds none back; it still removes the
	/// entries once the settle has passed, through bookkeeping transactions
	/// ([`forget_hold_record`]), since every other node's writes of their tables wait for them
	/// while this node's heartbeat stays fresh.
	fn adopt_hold_records_of_earlier_runs(&self, registered: u64, own: Vec<HoldRecord>) {
		self.registered_at_barrier.store(registered, std::sync::atomic::Ordering::SeqCst);
		let settle = abandoned_settle(self.id());
		remove_late_earlier_run_record(
			settle,
			self.transaction_factory().clone(),
			self.sequences().clone(),
			self.id(),
			registered,
		);
		if own.is_empty() {
			return;
		}
		// A read-only datastore commits no writes, so it holds none back: it only removes the
		// entries, once no commit of that run can land.
		if self.is_read_only() {
			for record in own {
				forget_hold_record_after(
					self.transaction_factory().clone(),
					self.sequences().clone(),
					record,
					settle,
				);
			}
			return;
		}
		// Every write of each table this node opens from now on is held back.
		self.begin_definition_holds(own.clone());
		// A watch ends each sooner once the catalog shows its index; the entry is removed only
		// once the settle has passed, by a task of its own.
		for record in own {
			settle_earlier_run_hold(
				settle,
				self.transaction_factory().clone(),
				self.sequences().clone(),
				Arc::downgrade(&self.remote_holds),
				record,
			);
		}
	}
}

/// The entries of definitions built inside their transactions (`!wd`) of the barriers from
/// `first` to `last`, read in `tx`.
async fn hold_records_between(tx: &Transaction, first: u64, last: u64) -> Result<Vec<HoldRecord>> {
	if first > last {
		return Ok(Vec::new());
	}
	let range = WriteBarrierHoldSeqPrefix {
		seq: first,
	}
	.range()?
	.resume_after(
		WriteBarrierHoldSeqPrefix {
			seq: last,
		}
		.range()?
		.end()
		.as_slice(),
		Direction::Backward,
	);
	tx.keys(range, u32::MAX, 0, None).await?.iter().map(|key| HoldRecord::decode(key)).collect()
}

/// How each of `records` whose definition has ended ended: whether it committed. One whose
/// definition may still commit is left out.
///
/// A defining node's heartbeat older than [`exclude_after`] ends a definition only while that
/// heartbeat carries the mark of a node that answers write barriers (`!wh`,
/// [`WriteBarrierHeartbeatKey`]): such a node's write fence refuses its commits once its heartbeat
/// lapses ([`surrealdb_datastore::triggers::WriteFence`]). A node without the mark, or without a
/// row, arms no fence and may still commit, so its definition ends only with its entry or its
/// index.
async fn definitions_ended(
	tx: &Transaction,
	records: &[HoldRecord],
) -> Result<Vec<(HoldRecord, bool)>> {
	let now = SystemClock::new().now();
	let excluded_before = now - exclude_after(tx.write_commit_bound());
	let mut ended = Vec::new();
	for record in records {
		let (ns, db, tb) = &record.table;
		let indexes = tx.all_tb_indexes(*ns, *db, tb, None).await?;
		if indexes.iter().any(|ix| ix.index_id == record.ix) {
			ended.push((record.clone(), true));
			continue;
		}
		let entry: Option<()> = tx.get_key(&record.key(), None).await?;
		if entry.is_none() {
			ended.push((record.clone(), false));
			continue;
		}
		// Only the defining node's own row and mark are read, and only while its entry stays.
		let lapsed = match tx.get_node(record.nd).await? {
			Some(nd) if nd.heartbeat < excluded_before => {
				let mark: Option<u64> = tx
					.get_key(
						&WriteBarrierHeartbeatKey {
							nd: record.nd,
						},
						None,
					)
					.await?;
				mark == Some(nd.heartbeat.value)
			}
			_ => false,
		};
		if lapsed {
			ended.push((record.clone(), false));
		}
	}
	Ok(ended)
}

/// End each of `holds` whose definition has ended ([`Datastore::watch_definition_holds`]).
async fn end_ended_definition_holds(
	tf: &TransactionFactory,
	sequences: &Sequences,
	holds: &RemoteHolds,
) -> Result<()> {
	let records: Vec<HoldRecord> =
		holds.lock().kept.iter().map(|kept| kept.record.clone()).collect();
	if records.is_empty() {
		return Ok(());
	}
	let tx = tf.transaction(TransactionType::Read, sequences.clone()).await?;
	let ended = catch!(tx, definitions_ended(&tx, &records).await);
	tx.cancel().await?;
	if ended.is_empty() {
		return Ok(());
	}
	// Taken out under the lock, and ended once it is released.
	let mut ending = Vec::new();
	holds.lock().kept.retain(|kept| {
		match ended.iter().find(|(record, _)| *record == kept.record) {
			Some((_, committed)) => {
				ending.push((Arc::clone(&kept.hold), *committed));
				false
			}
			None => true,
		}
	});
	let live = tf.live_writes();
	for (hold, committed) in ending {
		live.end_hold_as(&hold, committed);
	}
	Ok(())
}

/// Watch, every [`WRITE_BARRIER_POLL`], the holds a node that answers no write barrier keeps
/// ([`Datastore::hold_back_for_open_definitions_once_registered`]), ending each whose definition
/// has ended ([`end_ended_definition_holds`]), in a task of its own. It stops once no hold is kept,
/// once the datastore that keeps them is gone, or once the storage engine shuts down, and records
/// that it stopped ([`KeptHolds::watched`]); a read that fails otherwise is attempted again at the
/// next poll. A node that later answers barriers ends the same holds as it answers, which is
/// idempotent.
fn watch_holds_of_a_node_without_answers(
	tf: TransactionFactory,
	sequences: Sequences,
	holds: std::sync::Weak<parking_lot::Mutex<KeptHolds>>,
) {
	common::rt::spawn_detached(async move {
		loop {
			common::time::sleep(WRITE_BARRIER_POLL).await;
			// Without the datastore no write is held back any more.
			let Some(holds) = holds.upgrade() else {
				return;
			};
			{
				let mut kept = holds.lock();
				if kept.kept.is_empty() {
					kept.watched = false;
					return;
				}
			}
			if let Err(err) = end_ended_definition_holds(&tf, &sequences, &holds).await {
				if crate::kvs::is_shutdown_error(&err) {
					holds.lock().watched = false;
					return;
				}
				warn!(
					target: "surrealdb::core::kvs::write_barrier",
					error = %err,
					"could not learn how the index definitions holding back this node's writes ended"
				);
			}
		}
	});
}

/// Remove `record` from the store once `after` has passed, in a task of its own
/// ([`forget_hold_record`]): on the ambient tokio runtime, or on `wasm32-unknown-unknown`, which
/// has none, on the JavaScript event loop. Called from drop guards ([`ArmedHoldRecord`],
/// [`HoldRecordEnd`]), so a native call outside any runtime, such as a transaction dropped after
/// its runtime shut down, removes nothing: the node's next run takes the entry over and removes it
/// ([`Datastore::adopt_hold_records_of_earlier_runs`]), and other nodes stop holding back for it
/// once its heartbeat, marked as one of a node whose write fence is armed, lapses
/// ([`exclude_after`]).
pub(crate) fn forget_hold_record_after(
	tf: TransactionFactory,
	sequences: Sequences,
	record: HoldRecord,
	after: Duration,
) {
	let forget = async move {
		common::time::sleep(after).await;
		forget_hold_record(&tf, &sequences, &record).await;
	};
	#[cfg(all(target_family = "wasm", target_os = "unknown"))]
	common::rt::spawn_detached(forget);
	#[cfg(not(all(target_family = "wasm", target_os = "unknown")))]
	if let Ok(runtime) = tokio::runtime::Handle::try_current() {
		drop(runtime.spawn(forget));
	}
}

/// How many times a read of the settle of a hold is attempted, and how many failed removals of an
/// entry pass before each further one is logged.
const HOLD_RECORD_ATTEMPTS: u32 = 8;

/// Remove `record` from the store, in a bookkeeping transaction, retrying a remove that fails, with
/// a pause that doubles up to [`HOLD_RECORD_RETRY_CAP`], until it succeeds or the storage engine
/// shuts down: while the entry stays, every node holds back its writes of the table, so a remove is
/// never given up. The first [`HOLD_RECORD_ATTEMPTS`] failures pass quietly; each failure after
/// them is logged.
async fn forget_hold_record(tf: &TransactionFactory, sequences: &Sequences, record: &HoldRecord) {
	let mut pause = WRITE_BARRIER_POLL;
	let mut attempt: u32 = 0;
	loop {
		attempt = attempt.saturating_add(1);
		let removed = async {
			// A bookkeeping write, so a node open read-only still removes the entries its
			// earlier run left. Exempt from the heartbeat fence, which refuses this node's writes
			// while its heartbeat has lapsed and from the start of a shutdown: an entry goes only
			// once the defining transaction's commit cannot land, and while it stays every node
			// holds back its writes of the table.
			let tx = tf.bookkeeping(sequences.clone()).await?;
			tx.exempt_from_write_fence();
			catch!(tx, tx.clr_key(&record.key()).await);
			tx.commit().await
		}
		.await;
		match removed {
			Ok(()) => return,
			Err(err) if crate::kvs::is_shutdown_error(&err) => return,
			Err(err) => {
				if attempt >= HOLD_RECORD_ATTEMPTS {
					warn!(
						target: "surrealdb::core::kvs::write_barrier",
						table = %record.table.2,
						attempt,
						error = %err,
						"could not remove the entry that holds back other nodes' writes for an \
						 index built inside its defining transaction; retrying"
					);
				}
				common::time::sleep(pause).await;
				pause = pause.saturating_mul(2).min(HOLD_RECORD_RETRY_CAP);
			}
		}
	}
}

/// The longest pause between two attempts to remove an entry ([`forget_hold_record`]).
const HOLD_RECORD_RETRY_CAP: Duration = Duration::from_secs(30);

/// End, once [`ABANDONED_COMMIT_SETTLE`] has passed, the hold a node keeps for `record`, an entry
/// an earlier run of it left ([`Datastore::adopt_hold_records_of_earlier_runs`]), in a task of its
/// own: no commit of that run can land any more, so the catalog decides how the hold ends, as a
/// watch would ([`definitions_ended`]). Then remove the entry. A catalog that cannot be read
/// after a bounded number of attempts ends the hold as committed, which refuses the writes it
/// held back rather than letting through one that may lack the index; their retries are not held.
/// A watch that finds the index in the catalog sooner ends the hold sooner, whether or not the
/// node answers barriers ([`watch_holds_of_a_node_without_answers`]).
fn settle_earlier_run_hold(
	settle: Duration,
	tf: TransactionFactory,
	sequences: Sequences,
	holds: std::sync::Weak<parking_lot::Mutex<KeptHolds>>,
	record: HoldRecord,
) {
	common::rt::spawn_detached(async move {
		common::time::sleep(settle).await;
		let mut committed = true;
		let mut pause = WRITE_BARRIER_POLL;
		for attempt in 1..=HOLD_RECORD_ATTEMPTS {
			let read = async {
				let tx = tf.transaction(TransactionType::Read, sequences.clone()).await?;
				let (ns, db, tb) = &record.table;
				let indexes = catch!(tx, tx.all_tb_indexes(*ns, *db, tb, None).await);
				tx.cancel().await?;
				Ok::<_, anyhow::Error>(indexes.iter().any(|ix| ix.index_id == record.ix))
			}
			.await;
			match read {
				Ok(found) => {
					committed = found;
					break;
				}
				Err(_) if attempt < HOLD_RECORD_ATTEMPTS => {
					common::time::sleep(pause).await;
					pause = pause.saturating_mul(2).min(HOLD_RECORD_RETRY_CAP);
				}
				Err(_) => {}
			}
		}
		// Without the datastore no write is held back any more; the entry still goes.
		if let Some(holds) = holds.upgrade() {
			let mut ending = Vec::new();
			holds.lock().kept.retain(|kept| {
				if kept.record == record {
					ending.push(Arc::clone(&kept.hold));
					false
				} else {
					true
				}
			});
			let live = tf.live_writes();
			for hold in ending {
				live.end_hold_as(&hold, committed);
			}
		}
		forget_hold_record(&tf, &sequences, &record).await;
	});
}

/// Remove, once `settle` has passed, the entries raises of an earlier run of node `nd` left if
/// their commits landed only after this run first registered, at barrier `registered`, in a task
/// of its own. No task of that run removes them, and node `nd`'s heartbeat stays fresh, so until
/// they go every other node holds back its writes of the tables they name.
///
/// Every barrier this run raises is at or past its first own one
/// ([`surrealdb_datastore::triggers::LiveWrites::first_own_barrier`]), which is set once and read
/// while no raise of this run is between its commit and its record, so an entry of node `nd` past
/// `registered` and before that barrier, or past `registered` at all while this run has raised
/// none, is an earlier run's. A raise lands, if ever, within [`ABANDONED_COMMIT_SETTLE`] of its
/// commit, which was before this run registered. Its build failed with the raise, so its
/// definition never commits, and the hold the other nodes keep for it ends once the entry is gone.
///
/// A read that fails is attempted again, with a pause that doubles up to
/// [`HOLD_RECORD_RETRY_CAP`], until it succeeds or the storage engine shuts down.
fn remove_late_earlier_run_record(
	settle: Duration,
	tf: TransactionFactory,
	sequences: Sequences,
	nd: Uuid,
	registered: u64,
) {
	common::rt::spawn_detached(async move {
		common::time::sleep(settle).await;
		let first = registered.saturating_add(1);
		let mut pause = WRITE_BARRIER_POLL;
		let mut attempt: u32 = 0;
		loop {
			attempt = attempt.saturating_add(1);
			let found = async {
				let live = tf.live_writes();
				// Judged while no raise of this run is between its commit and its record.
				let _raising = live.lock_raises().await;
				let last = live.first_own_barrier().map_or(u64::MAX, |own| own.saturating_sub(1));
				let tx = tf.transaction(TransactionType::Read, sequences.clone()).await?;
				let mut records = catch!(tx, hold_records_between(&tx, first, last).await);
				tx.cancel().await?;
				records.retain(|record| record.nd == nd);
				Ok::<_, anyhow::Error>(records)
			}
			.await;
			match found {
				Ok(records) => {
					for record in records {
						forget_hold_record(&tf, &sequences, &record).await;
					}
					return;
				}
				Err(err) if crate::kvs::is_shutdown_error(&err) => return,
				Err(err) => {
					if attempt >= HOLD_RECORD_ATTEMPTS {
						warn!(
							target: "surrealdb::core::kvs::write_barrier",
							attempt,
							error = %err,
							"could not look for an entry an earlier run of this node left of an \
							 index built inside its defining transaction; retrying"
						);
					}
					common::time::sleep(pause).await;
					pause = pause.saturating_mul(2).min(HOLD_RECORD_RETRY_CAP);
				}
			}
		}
	});
}

/// Removes, as the defining transaction ends, the entry that makes every node answering a
/// barrier hold back the writes of its table for a definition built inside that transaction
/// ([`WriteBarrier::take_hold_record`]). A node that finds the entry gone, and the index not in the
/// catalog, lets the writes it held back go on, so the entry goes only once the transaction's
/// commit can no longer land: at once after a commit, which has landed, and after a rollback whose
/// commit did not apply; [`ABANDONED_COMMIT_SETTLE`] after a commit whose outcome is unknown, and
/// after an end that runs neither action, such as a transaction dropped unfinished.
///
/// Registered as both the commit and the rollback action of the transaction, which share one
/// [`HoldRecordEnd`]: whichever runs first removes the entry, and the last to be dropped removes
/// it after the settle if neither ran. Both are scoped to the save point the definition was made
/// in ([`ActionScope::SavePoint`]): a rollback of it undoes the definition, and removes the entry
/// then, while a release leaves both queued for the scope it folds into.
pub(crate) struct ForgetHoldRecord(Arc<HoldRecordEnd>);

/// The removal both halves of a [`ForgetHoldRecord`] share.
pub(crate) struct HoldRecordEnd {
	tf: TransactionFactory,
	sequences: Sequences,
	/// The defining transaction, asked on rollback whether its commit may still land.
	statement: std::sync::Weak<Transaction>,
	/// Taken by the first removal; still here once both halves are dropped only if neither ran.
	record: parking_lot::Mutex<Option<HoldRecord>>,
}

impl ForgetHoldRecord {
	/// The commit and the rollback halves of the removal of `record`, for `statement`.
	pub(crate) fn pair(
		tf: TransactionFactory,
		sequences: Sequences,
		statement: &Arc<Transaction>,
		record: HoldRecord,
	) -> (Self, Self) {
		let end = Arc::new(HoldRecordEnd {
			tf,
			sequences,
			statement: Arc::downgrade(statement),
			record: parking_lot::Mutex::new(Some(record)),
		});
		(Self(Arc::clone(&end)), Self(end))
	}

	/// Register the removal of `record`, the entry a build's barrier carries, on `statement`, the
	/// transaction that defines its index and holds its table's writes back with `hold`.
	///
	/// A transaction that closed before both halves were registered runs neither, and the entry
	/// goes as its end says ([`Self::forget_as_ended`]). A rollback of the save point the
	/// definition was made in takes that save point's actions off the transaction before it awaits
	/// anything, so a pair registered after that waits for the enclosing scope instead; the hold,
	/// registered in that save point with the definition, ends with the rollback, without a commit,
	/// and the entry goes then.
	pub(crate) async fn register(
		tf: TransactionFactory,
		sequences: Sequences,
		statement: &Arc<Transaction>,
		hold: Option<Arc<DefinitionHold>>,
		record: HoldRecord,
	) {
		let (on_commit, on_rollback) = Self::pair(tf, sequences, statement, record);
		let ended = on_rollback.share();
		statement.on_commit(Box::new(on_commit)).await;
		statement.on_rollback(Box::new(on_rollback)).await;
		if statement.closed() {
			ended.forget_as_ended();
		} else if let Some(hold) = hold {
			common::rt::spawn_detached(async move {
				if hold.released().await {
					ended.forget_as_ended();
				}
			});
		}
	}

	/// Another handle on the same removal, for a caller that registered both halves on a
	/// transaction that may have ended first ([`Self::forget_as_ended`]).
	pub(crate) fn share(&self) -> Self {
		Self(Arc::clone(&self.0))
	}

	/// Remove the entry as the defining transaction's end does, for a transaction that ended
	/// before both halves were registered on it, and so runs neither: at once unless its commit
	/// may still land. Removes nothing once either half has run.
	pub(crate) fn forget_as_ended(&self) {
		self.0.forget_as_ended();
	}
}

impl HoldRecordEnd {
	fn forget(&self, after: Duration) {
		if let Some(record) = self.record.lock().take() {
			forget_hold_record_after(self.tf.clone(), self.sequences.clone(), record, after);
		}
	}

	/// [`Self::forget`], after [`ABANDONED_COMMIT_SETTLE`] while the defining transaction's commit
	/// may still land, or once it is gone, and at once otherwise.
	fn forget_as_ended(&self) {
		let landing =
			self.statement.upgrade().is_none_or(|statement| statement.commit_outcome_unknown());
		self.forget(if landing {
			ABANDONED_COMMIT_SETTLE
		} else {
			Duration::ZERO
		});
	}
}

impl Drop for HoldRecordEnd {
	fn drop(&mut self) {
		self.forget(ABANDONED_COMMIT_SETTLE);
	}
}

impl CommitAction for ForgetHoldRecord {
	fn run(self: Box<Self>) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> {
		self.0.forget(Duration::ZERO);
		Box::pin(async {})
	}

	/// Scoped to the save point the definition was made in: a rollback of it undoes the
	/// definition and drops this half, while its rollback half removes the entry at once.
	fn scope(&self) -> ActionScope {
		ActionScope::SavePoint
	}
}

impl RollbackAction for ForgetHoldRecord {
	fn run(
		self: Box<Self>,
		_drain_started_at: web_time::Instant,
	) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send>> {
		self.0.forget_as_ended();
		Box::pin(async { Ok(()) })
	}

	/// Run by a rollback of the save point the definition was made in, which undoes the
	/// definition: no commit of the transaction can land it any more, so the entry goes at once.
	fn scope(&self) -> ActionScope {
		ActionScope::SavePoint
	}
}

/// [`ABANDONED_COMMIT_SETTLE`], or a test's shorter settle for `node`, after which a commit `node`
/// abandoned can no longer land: the holds a node took over from an earlier run of it end
/// then ([`settle_earlier_run_hold`]), and an entry whose raise was abandoned is removed then
/// ([`ArmedHoldRecord`]).
fn abandoned_settle(#[allow(unused_variables)] node: Uuid) -> Duration {
	#[cfg(test)]
	if let Some(settle) = test_wait::settle(node) {
		return settle;
	}
	ABANDONED_COMMIT_SETTLE
}

/// A shorter [`WRITE_BARRIER_WAIT`] per node, for the tests of what a wait that gives up does.
#[cfg(test)]
pub(crate) mod test_wait {
	use std::collections::HashMap;
	use std::sync::{Mutex, OnceLock};
	use std::time::Duration;

	use uuid::Uuid;

	fn bounds() -> &'static Mutex<HashMap<Uuid, Duration>> {
		static BOUNDS: OnceLock<Mutex<HashMap<Uuid, Duration>>> = OnceLock::new();
		BOUNDS.get_or_init(Default::default)
	}

	/// Bounds the waits of `node` by `bound` until dropped.
	pub(crate) struct Bounded(Uuid);

	impl Drop for Bounded {
		fn drop(&mut self) {
			bounds().lock().unwrap_or_else(std::sync::PoisonError::into_inner).remove(&self.0);
		}
	}

	pub(crate) fn bound_waits(node: Uuid, bound: Duration) -> Bounded {
		bounds().lock().unwrap_or_else(std::sync::PoisonError::into_inner).insert(node, bound);
		Bounded(node)
	}

	pub(super) fn bound(node: Uuid) -> Option<Duration> {
		bounds().lock().unwrap_or_else(std::sync::PoisonError::into_inner).get(&node).copied()
	}

	fn settles() -> &'static Mutex<HashMap<Uuid, Duration>> {
		static SETTLES: OnceLock<Mutex<HashMap<Uuid, Duration>>> = OnceLock::new();
		SETTLES.get_or_init(Default::default)
	}

	/// Settles the commits `node` abandons after `settle` until dropped
	/// ([`super::abandoned_settle`]).
	pub(crate) struct Settled(Uuid);

	impl Drop for Settled {
		fn drop(&mut self) {
			settles().lock().unwrap_or_else(std::sync::PoisonError::into_inner).remove(&self.0);
		}
	}

	pub(crate) fn shorten_abandoned_settle(node: Uuid, settle: Duration) -> Settled {
		settles().lock().unwrap_or_else(std::sync::PoisonError::into_inner).insert(node, settle);
		Settled(node)
	}

	pub(super) fn settle(node: Uuid) -> Option<Duration> {
		settles().lock().unwrap_or_else(std::sync::PoisonError::into_inner).get(&node).copied()
	}

	/// What runs while a registration of a node is open, just before it commits.
	type Hook = std::sync::Arc<
		dyn Fn() -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> + Send + Sync,
	>;

	fn hooks() -> &'static Mutex<HashMap<Uuid, Hook>> {
		static HOOKS: OnceLock<Mutex<HashMap<Uuid, Hook>>> = OnceLock::new();
		HOOKS.get_or_init(Default::default)
	}

	/// Runs a hook in each registration of a node until dropped
	/// ([`before_registration_commits`]).
	pub(crate) struct Hooked(Uuid);

	impl Drop for Hooked {
		fn drop(&mut self) {
			hooks().lock().unwrap_or_else(std::sync::PoisonError::into_inner).remove(&self.0);
		}
	}

	/// Run `hook` in every registration of `node` while its transaction is open, once it has read
	/// what it reads and just before it commits, until the returned guard is dropped.
	pub(crate) fn before_registration_commits(
		node: Uuid,
		hook: impl Fn() -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>
		+ Send
		+ Sync
		+ 'static,
	) -> Hooked {
		hooks()
			.lock()
			.unwrap_or_else(std::sync::PoisonError::into_inner)
			.insert(node, std::sync::Arc::new(hook));
		Hooked(node)
	}

	/// Run the hook set for `node`, if any ([`before_registration_commits`]).
	pub(crate) async fn registration_committing(node: Uuid) {
		let hook =
			hooks().lock().unwrap_or_else(std::sync::PoisonError::into_inner).get(&node).cloned();
		if let Some(hook) = hook {
			hook().await;
		}
	}

	fn raise_hooks() -> &'static Mutex<HashMap<Uuid, Hook>> {
		static HOOKS: OnceLock<Mutex<HashMap<Uuid, Hook>>> = OnceLock::new();
		HOOKS.get_or_init(Default::default)
	}

	/// Runs a hook in each raise of a node's builds until dropped ([`once_raise_commits`]).
	pub(crate) struct RaiseHooked(Uuid);

	impl Drop for RaiseHooked {
		fn drop(&mut self) {
			raise_hooks().lock().unwrap_or_else(std::sync::PoisonError::into_inner).remove(&self.0);
		}
	}

	/// Run `hook` in every raise that carries an entry of a definition built on `node`, once its
	/// commit has returned and before the raise answers, until the returned guard is dropped.
	pub(crate) fn once_raise_commits(
		node: Uuid,
		hook: impl Fn() -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>
		+ Send
		+ Sync
		+ 'static,
	) -> RaiseHooked {
		raise_hooks()
			.lock()
			.unwrap_or_else(std::sync::PoisonError::into_inner)
			.insert(node, std::sync::Arc::new(hook));
		RaiseHooked(node)
	}

	/// Run the hook set for `node`, if any ([`once_raise_commits`]).
	pub(crate) async fn after_raise_commits(node: Uuid) {
		let hook = raise_hooks()
			.lock()
			.unwrap_or_else(std::sync::PoisonError::into_inner)
			.get(&node)
			.cloned();
		if let Some(hook) = hook {
			hook().await;
		}
	}
}

#[cfg(test)]
mod tests {
	use std::time::Duration;

	use super::*;

	#[test]
	fn the_exclusion_window_covers_the_fence_the_commit_bound_the_settle_and_the_clock_margin() {
		let default = surrealdb_datastore::triggers::WRITE_COMMIT_BOUND;
		let longer = default + Duration::from_secs(30);
		assert_eq!(exclude_after(longer) - exclude_after(default), Duration::from_secs(30));
		assert_eq!(
			exclude_after(default),
			WRITE_FENCE_STALE_AFTER
				+ default + surrealdb_datastore::triggers::ABANDONED_COMMIT_SETTLE
				+ WRITE_BARRIER_CLOCK_MARGIN
		);
	}

	/// A node that has answered no barrier, on a store where none has been raised, records an
	/// answer of 0 without waiting for its open write transactions, since no build waits on that
	/// answer: one still open while the answer is made is neither waited for nor fenced, and
	/// commits.
	#[tokio::test]
	async fn an_answer_to_no_barrier_waits_for_no_open_writer() -> Result<()> {
		let ds = Datastore::builder().without_maintenance_tasks().build_with_path("memory").await?;
		let tb = crate::val::TableName::from("t");
		let record = crate::key::schema::RecordKey {
			ns: crate::catalog::NamespaceId(0),
			db: crate::catalog::DatabaseId(0),
			tb: std::borrow::Cow::Borrowed(&tb),
			id: std::borrow::Cow::Owned(crate::val::RecordIdKey::Number(1)),
		};
		let tx = ds.transaction(TransactionType::Write).await?;
		tx.set(crate::key::KVKey::encode_key(&record)?, b"v".to_vec()).await?;
		let answering = tokio_util::sync::CancellationToken::new();
		// Bounded well inside `WRITE_BARRIER_WAIT`, so an answer that waits for the open writer
		// fails here rather than running out its bound.
		let answered =
			tokio::time::timeout(Duration::from_secs(10), ds.answer_write_barrier(&answering))
				.await
				.expect("the answer waits for no open write transaction")?;
		assert!(answered, "the first answer is recorded");
		tx.commit().await?;
		assert!(!ds.answer_write_barrier(&answering).await?, "an answer of 0 stands until a raise");
		Ok(())
	}
}
