//! The groups of an aggregate's morsels, merged by partitions.
//!
//! A morsel of a pipeline that folds rows into the groups of a keyed aggregate hands the merge the
//! groups its rows opened, each with the states its rows folded. The serial fold is the morsels'
//! groups folded into one another in the order the morsels are read: an accumulator that appends
//! keeps the serial order, and a column that is not aggregated keeps the value the earliest morsel
//! evaluated. Merging them one after the other on the statement's task is the same fold with no
//! parallelism, so the groups of the morsels that have ended wait until a window of them has
//! gathered ([`Policy::partials_ready`]) and are merged together:
//!
//! 1. The key space is divided into ranges by splitters drawn from the keys the morsels hold
//!    ([`Splitters`]). A range, not a hash, because two keys that compare equal under `Value: Ord`
//!    are one group while their hashes may differ, and the ranges keep every key that compares
//!    equal to another in one partition.
//! 2. Each morsel's groups are divided by the splitters, a group moved whole into the partition its
//!    key routes to ([`Groups::split`]).
//! 3. Each partition folds the shares of the morsels in the order of the morsels, on a worker or on
//!    the statement's task.
//! 4. The partitions' groups follow one another in key order, and are held divided: the splitters
//!    drawn at the first merge divide every later one, and each later merge folds a partition's
//!    shares into the groups that partition holds. The statement's own groups, which follow the
//!    groups held, are divided as the first share of the next merge.
//! 5. The held partitions are put back into the statement's groups, ahead of what those hold, by a
//!    concatenation in partition order, which is the key order the serial fold answers: before the
//!    statement runs rows itself, absorbs a result that does not wait, or finishes
//!    ([`Pending::flush`]), and as soon as the lease no longer covers what they hold, so the
//!    statement's groups spill as they would have.
//!
//! The width of the merge is the statement's own task and the places it can take at that moment;
//! the partitions are as many as the statement's cap on places allows ([`Policy::partitions`]).
//! With too few groups to repay a division ([`Policy::worth_partitioning`]) and nothing held, the
//! groups are folded in order into the statement's, as a merge of one partition does. A morsel
//! whose groups spilled ([`MorselResult::spilled`]) is merged at once, after the groups that wait:
//! its runs and the statement's merge by key ([`super::super::host`]'s spilled groups).

use std::sync::Arc;

use super::super::groups::Groups;
use super::super::interp::State;
use super::super::partition::Splitters;
use super::super::program::Program;
use super::merge::{BodyBreakers, absorb, merge_groups};
use super::places::{Asking, Place};
use super::run::MorselResult;
use crate::exec::memory::Reservation;
use crate::exec::planner::placement::Policy;
use crate::exec::{ExecutionContext, FlowResult};
use crate::expr::ControlFlow;

/// The sample of each morsel's keys a splitter is drawn from: the keys of about this many groups
/// per partition.
const SAMPLE_PER_PARTITION: usize = 64;

/// The results of morsels whose groups wait to be merged together, in the order of the morsels.
#[derive(Default)]
pub(super) struct Pending {
	results: Vec<MorselResult>,
	/// The groups the results' aggregates hold between them.
	groups: usize,
	/// The run's registration, once a merge of these results has asked it for places.
	asking: Asking,
	/// By aggregate, the groups merged so far divided into partitions, which the merges of later
	/// results fold into partition by partition. They hold the groups of every result merged
	/// before what the statement's own groups hold; see [`Pending::flush`].
	held: Vec<Option<Held>>,
}

/// An aggregate's groups held divided into partitions by the one set of splitters every merge of
/// the run divides by, in partition order, which is key order.
struct Held {
	splitters: Arc<Splitters>,
	parts: Vec<Groups>,
	/// What the partitions hold, charged to the query's lease. Handed to the statement's account
	/// when the partitions are put back into its groups.
	account: Reservation,
}

impl Held {
	/// Put these partitions back into aggregate `at`'s groups, ahead of what those hold, and hand
	/// their charge to the aggregate's account.
	fn restore(mut self, at: usize, state: &mut State) -> FlowResult<()> {
		let later = state.groups[at].take();
		let mut whole = Groups::concat(self.parts).map_err(ControlFlow::Err)?;
		if let Some(later) = later.filter(|later| !later.is_empty()) {
			merge_groups(&mut whole, Some(later))?;
		}
		state.groups[at] = whole;
		state.group_accounts[at].adopt(&mut self.account)?;
		self.account.clear();
		Ok(())
	}
}

impl Pending {
	/// Whether `result`'s groups may wait. They may when the pipeline only groups by keys, every
	/// aggregate's groups are in hand, and the result does not change what comes after it.
	fn defers(
		program: &Program,
		breakers: &BodyBreakers,
		policy: Policy,
		result: &MorselResult,
	) -> bool {
		policy.defers_partials()
			&& breakers.paged.is_none()
			&& breakers.sorts.is_empty()
			&& !breakers.aggregates.is_empty()
			&& breakers.aggregates.iter().all(|&aggregate| {
				let at = aggregate as usize;
				program.aggregates[at].keys > 0 && result.groups[at].is_some()
			})
	}

	/// Take `result`: its groups wait for the merge when they may, and the merge runs once enough
	/// have gathered; otherwise the groups that wait are merged and then `result`, as a morsel of
	/// any other pipeline is.
	pub(super) async fn take(
		&mut self,
		program: &Arc<Program>,
		breakers: &BodyBreakers,
		policy: Policy,
		result: MorselResult,
		state: &mut State,
		ctx: &ExecutionContext,
	) -> FlowResult<()> {
		if Self::defers(program, breakers, policy, &result) {
			self.groups += breakers
				.aggregates
				.iter()
				.filter_map(|&aggregate| result.groups[aggregate as usize].as_ref())
				.map(Groups::len)
				.sum::<usize>();
			self.results.push(result);
			if policy.partials_ready(self.results.len(), self.groups) {
				self.merge(program, breakers, policy, state, ctx).await?;
			}
			return Ok(());
		}
		self.flush(program, breakers, policy, state, ctx).await?;
		absorb(program, breakers, result, state, ctx).await
	}

	/// Merge the groups that wait, then put every aggregate's groups back into the statement's,
	/// the held partitions before what the statement's own groups hold. A statement that runs
	/// rows itself, absorbs a result or finishes calls this first, so what it folds follows the
	/// groups of the morsels before it and it meets every group in its own.
	pub(super) async fn flush(
		&mut self,
		program: &Arc<Program>,
		breakers: &BodyBreakers,
		policy: Policy,
		state: &mut State,
		ctx: &ExecutionContext,
	) -> FlowResult<()> {
		self.merge(program, breakers, policy, state, ctx).await?;
		for (at, held) in self.held.iter_mut().enumerate() {
			if let Some(held) = held.take() {
				held.restore(at, state)?;
			}
		}
		Ok(())
	}

	/// Merge the groups that wait: into the partitions held, once the groups are many enough to
	/// be divided, and into the statement's otherwise. Then take the rest of each result as the
	/// merge of one morsel does.
	async fn merge(
		&mut self,
		program: &Arc<Program>,
		breakers: &BodyBreakers,
		policy: Policy,
		state: &mut State,
		ctx: &ExecutionContext,
	) -> FlowResult<()> {
		if self.results.is_empty() {
			return Ok(());
		}
		let mut results = std::mem::take(&mut self.results);
		self.groups = 0;
		if self.held.len() < state.groups.len() {
			self.held.resize_with(state.groups.len(), || None);
		}
		for &aggregate in &breakers.aggregates {
			let at = aggregate as usize;
			let parts: Vec<Groups> =
				results.iter_mut().filter_map(|result| result.groups[at].take()).collect();
			let held = self.held[at].take();
			let merged = merged(held, at, parts, policy, state, ctx).await;
			self.asking.note(state);
			let mut merged = merged?;
			for result in &mut results {
				if let Some(account) = result.group_accounts.get_mut(at) {
					match &mut merged {
						Some(held) => held.account.adopt(account)?,
						None => state.group_accounts[at].adopt(account)?,
					}
					account.clear();
				}
			}
			if let Some(mut held) = merged {
				// The reservations adopted from the results cover their groups before the merge;
				// what the merge folded together is given back.
				held.account.settle(held.parts.iter().map(Groups::bytes).sum());
				// Partitions the lease no longer covers go back to the statement, whose groups
				// spill.
				if held.account.wants_spill() {
					held.restore(at, state)?;
				} else {
					self.held[at] = Some(held);
				}
			}
		}
		for result in results {
			absorb(program, breakers, result, state, ctx).await?;
		}
		Ok(())
	}
}

/// `parts`, the groups of morsels in the order of the morsels, merged after the groups of
/// aggregate `at` merged before them: `held`, then what the statement's own groups hold. Where
/// nothing is held and the groups are too few to repay a division, `parts` are folded into the
/// statement's groups and nothing is held. Otherwise every one of them is divided by the held
/// splitters, or by splitters drawn from their keys when nothing is held, and each partition
/// folds its shares in that order, on a worker or on the statement's task; the partitions are
/// held, and the statement's groups left empty.
async fn merged(
	held: Option<Held>,
	at: usize,
	parts: Vec<Groups>,
	policy: Policy,
	state: &mut State,
	ctx: &ExecutionContext,
) -> FlowResult<Option<Held>> {
	let statement = state.groups[at].as_ref().map_or(0, Groups::len);
	let total: usize = parts.iter().map(Groups::len).sum::<usize>() + statement;
	if held.is_none() && (parts.len() < 2 || !policy.worth_partitioning(total)) {
		let folded = fold(parts).map_err(ControlFlow::Err)?;
		merge_groups(&mut state.groups[at], folded)?;
		return Ok(None);
	}
	let width = policy.partitions(policy.place_cap().saturating_add(1));
	let mut places = Vec::new();
	#[cfg(not(target_family = "wasm"))]
	if policy.may_use_workers() {
		let registration = super::places::of(state);
		while places.len() + 1 < width {
			let Some(place) = registration.acquire(policy) else {
				break;
			};
			places.push(place);
		}
	}
	// What the statement's groups hold follows the held groups and precedes the morsels'.
	let mut later: Vec<Groups> = Vec::with_capacity(parts.len() + 1);
	if let Some(own) = state.groups[at].as_mut().filter(|own| !own.is_empty()) {
		let empty = own.empty_like();
		later.push(std::mem::replace(own, empty));
	}
	later.extend(parts.into_iter().filter(|part| !part.is_empty()));
	let empty = state.groups[at]
		.as_ref()
		.map(Groups::empty_like)
		.or_else(|| later.first().map(Groups::empty_like))
		.ok_or_else(|| {
			ControlFlow::Err(anyhow::anyhow!("a morsel merged groups of another kind"))
		})?;
	#[cfg(test)]
	if held.is_some() {
		super::test_hooks::note_held_merge(ctx);
	}
	let (splitters, mut partitions, account) = match held {
		Some(held) => (
			held.splitters,
			held.parts.into_iter().map(|part| vec![part]).collect::<Vec<_>>(),
			held.account,
		),
		None => {
			let stride = (total / (SAMPLE_PER_PARTITION * width)).max(1);
			let splitters = Splitters::from_samples(
				later.iter().map(|part| part.sample(stride)).collect(),
				width,
			);
			if splitters.partitions() < 2 || later.iter().any(|part| !part.spillable()) {
				let folded = fold(later).map_err(ControlFlow::Err)?;
				merge_groups(&mut state.groups[at], folded)?;
				return Ok(None);
			}
			let partitions = (0..splitters.partitions()).map(|_| Vec::new()).collect();
			let account = state.group_accounts[at]
				.memory()
				.map_or_else(Reservation::unbounded, |memory| memory.reservation());
			(Arc::new(splitters), partitions, account)
		}
	};
	// The groups the statement held are now held by the partitions, so their reservation
	// moves with them.
	let mut account = account;
	account.adopt(&mut state.group_accounts[at])?;
	state.group_accounts[at].clear();
	#[cfg(test)]
	super::test_hooks::note_partitioned(ctx, splitters.partitions());
	#[cfg(not(test))]
	let _ = ctx;
	// Each later set of groups, divided by the splitters.
	let jobs: Vec<Job<Vec<Groups>>> = later
		.into_iter()
		.map(|part| {
			let splitters = Arc::clone(&splitters);
			Box::new(move || part.split(&splitters)) as Job<Vec<Groups>>
		})
		.collect();
	let shares = run(&mut places, jobs).await?;
	// Each partition's held groups, then its shares in order.
	for share in shares {
		if share.len() != partitions.len() {
			return Err(ControlFlow::Err(anyhow::anyhow!(
				"groups were divided into another number of partitions"
			)));
		}
		for (partition, part) in partitions.iter_mut().zip(share) {
			partition.push(part);
		}
	}
	let jobs: Vec<Job<anyhow::Result<Option<Groups>>>> = partitions
		.into_iter()
		.map(|shares| Box::new(move || fold(shares)) as Job<anyhow::Result<Option<Groups>>>)
		.collect();
	let mut parts = Vec::with_capacity(splitters.partitions());
	for folded in run(&mut places, jobs).await? {
		parts.push(folded.map_err(ControlFlow::Err)?.unwrap_or_else(|| empty.empty_like()));
	}
	Ok(Some(Held {
		splitters,
		parts,
		account,
	}))
}

/// `parts` folded one into the one before it, in order; `None` of none.
fn fold(parts: Vec<Groups>) -> anyhow::Result<Option<Groups>> {
	let mut parts = parts.into_iter().filter(|part| !part.is_empty());
	let Some(mut folded) = parts.next() else {
		return Ok(None);
	};
	for part in parts {
		folded.absorb(part)?;
	}
	Ok(Some(folded))
}

/// A piece of the merge that holds no reference to the statement.
type Job<T> = Box<dyn FnOnce() -> T + Send>;

/// Run `jobs`, each on a place's own thread while places last and on this task otherwise, and
/// answer what each answered, in the order of the jobs. A place goes back to the pool as its job
/// ends.
#[cfg_attr(
	target_family = "wasm",
	expect(unused_variables, clippy::ptr_arg, reason = "a target without threads takes no place")
)]
async fn run<T: Send + 'static>(places: &mut Vec<Place>, jobs: Vec<Job<T>>) -> FlowResult<Vec<T>> {
	let mut answers: Vec<Option<T>> = (0..jobs.len()).map(|_| None).collect();
	let mut here = Vec::new();
	#[cfg(not(target_family = "wasm"))]
	let mut away = Vec::new();
	for (at, job) in jobs.into_iter().enumerate() {
		#[cfg(not(target_family = "wasm"))]
		if let Some(place) = places.pop() {
			away.push((
				at,
				tokio::task::spawn_blocking(move || {
					let answer = job();
					drop(place);
					answer
				}),
			));
			continue;
		}
		here.push((at, job));
	}
	for (at, job) in here {
		answers[at] = Some(job());
	}
	#[cfg(not(target_family = "wasm"))]
	for (at, handle) in away {
		answers[at] = Some(handle.await.map_err(|e| {
			ControlFlow::Err(anyhow::anyhow!("a task merging the groups of morsels failed: {e}"))
		})?);
	}
	answers
		.into_iter()
		.map(|answer| {
			answer.ok_or_else(|| {
				ControlFlow::Err(anyhow::anyhow!(
					"a task merging the groups of morsels answered nothing"
				))
			})
		})
		.collect()
}
