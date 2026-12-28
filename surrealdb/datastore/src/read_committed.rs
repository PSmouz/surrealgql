//! Per-statement snapshot (`READ COMMITTED`) transaction wrapper over any [`TransactionBuilder`].
//!
//! A `ReadCommittedTx` keeps:
//! - A committed read snapshot (`read_tx`) that advances to the latest committed state whenever
//!   [`Transactable::refresh_read_snapshot`] is called at the start of each SQL statement.
//! - An ordered in-memory write overlay (`writes`) carrying all uncommitted puts and deletes of
//!   this transaction, merged on reads and scans so the transaction always sees its own writes.
//! - A savepoint stack supporting arbitrary nested `SAVEPOINT` / `RELEASE` / `ROLLBACK TO`. A
//!   savepoint is a mark into an undo log of the overlay changes made while it is open, so opening
//!   and releasing one costs O(1) and a rollback costs O(changes made since it opened).
//! - First-observed committed values (`base_values`) for every modified or locked-read key so
//!   [`Transactable::commit`] applies all buffered writes atomically in a single backend write
//!   transaction and rejects write-write conflicts with [`Error::TransactionConflict`].
//!
//! At commit, each key with a recorded base value is read again inside the backend write
//! transaction and compared with that base value. A key this transaction only read with
//! [`Transactable::getu`] is read there with the backend's own `getu`, so the backend's conflict
//! detection covers it until the write transaction commits; a written key joins the backend's
//! conflict set through its write. A locked read is therefore exactly as shared as the backend's
//! ([`Transactable::shared_locked_reads`]).
//!
//! The timestamp oracle and the version stamps are the backend's: they are forwarded from it.

use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use surrealdb_kvs::api::{BoxFut, KeysResult, ScanResult, Transactable};
use surrealdb_kvs::err::{Error, Result};
use surrealdb_kvs::timestamp::{BoxTimeStamp, BoxTimeStampImpl, TimeStampImpl};
use surrealdb_kvs::{Key, KeyRange, TransactionBuilder, TransactionType, Val};
use tokio::sync::RwLock;

#[derive(Clone, Debug)]
enum WriteOp {
	Put(Val),
	Del,
}

/// One change to the overlay made while a savepoint is open, holding what a rollback restores.
enum Undo {
	/// `writes[key]` was replaced; `prev` is the entry it held, `None` when it held none.
	Write {
		key: Vec<u8>,
		prev: Option<WriteOp>,
	},
	/// `base_values[key]` was recorded. A key's base value is recorded at most once, so a
	/// rollback removes it.
	Base {
		key: Vec<u8>,
	},
}

struct State {
	read_tx: Option<Box<dyn Transactable>>,
	writes: BTreeMap<Vec<u8>, WriteOp>,
	base_values: BTreeMap<Vec<u8>, Option<Val>>,
	/// The overlay changes made since the outermost open savepoint, oldest first. Empty while no
	/// savepoint is open.
	undo: Vec<Undo>,
	/// For each open savepoint, innermost last, the length of `undo` when it opened.
	savepoints: Vec<usize>,
}

impl State {
	/// Buffer `op` for `key`, logging the replaced entry while a savepoint is open.
	fn write(&mut self, key: Vec<u8>, op: WriteOp) {
		if self.savepoints.is_empty() {
			self.writes.insert(key, op);
		} else {
			let prev = self.writes.insert(key.clone(), op);
			self.undo.push(Undo::Write {
				key,
				prev,
			});
		}
	}

	/// Record `val` as the committed value of `key` first observed by this transaction, unless one
	/// is recorded already, logging the insertion while a savepoint is open.
	fn record_base(&mut self, key: &[u8], val: Option<Val>) {
		if self.base_values.contains_key(key) {
			return;
		}
		self.base_values.insert(key.to_vec(), val);
		if !self.savepoints.is_empty() {
			self.undo.push(Undo::Base {
				key: key.to_vec(),
			});
		}
	}
}

/// Backend-agnostic `READ COMMITTED` transaction with per-statement snapshot refresh.
pub struct ReadCommittedTx {
	builder: Arc<Box<dyn TransactionBuilder>>,
	done: AtomicBool,
	write: bool,
	state: RwLock<State>,
	/// The backend's [`Transactable::timestamp_impl`], read when the transaction opened.
	timestamp_impl: Arc<dyn TimeStampImpl>,
	/// The backend's [`Transactable::version_impl`], read when the transaction opened.
	version_impl: Arc<dyn TimeStampImpl>,
	/// The backend's [`Transactable::shared_locked_reads`], read when the transaction opened.
	shared_locked_reads: bool,
}

/// A timestamp implementation shared by every call that hands one out.
struct SharedTimeStampImpl(Arc<dyn TimeStampImpl>);

impl TimeStampImpl for SharedTimeStampImpl {
	fn earliest(&self) -> BoxTimeStamp {
		self.0.earliest()
	}

	fn create_from_versionstamp(&self, version: u128) -> Option<BoxTimeStamp> {
		self.0.create_from_versionstamp(version)
	}

	fn create_from_datetime(&self, dt: chrono::DateTime<chrono::Utc>) -> Option<BoxTimeStamp> {
		self.0.create_from_datetime(dt)
	}

	fn decode(&self, bytes: &[u8]) -> Result<BoxTimeStamp> {
		self.0.decode(bytes)
	}
}

/// An overlay entry as a scan merges it. A named function rather than a closure, so the scan
/// futures that hold the iterator stay `Send`.
fn overlay_entry<'a>((key, op): (&'a Vec<u8>, &'a WriteOp)) -> (&'a [u8], &'a WriteOp) {
	(key.as_slice(), op)
}

fn push_key(out: &mut KeysResult, rem_skip: &mut u32, limit: usize, k: Vec<u8>) {
	if *rem_skip > 0 {
		*rem_skip -= 1;
	} else if out.keys.len() < limit {
		out.key_bytes += k.len() as u64;
		out.keys.push(k);
	}
}

fn push_val(out: &mut ScanResult, rem_skip: &mut u32, limit: usize, k: Vec<u8>, v: Val) {
	if *rem_skip > 0 {
		*rem_skip -= 1;
	} else if out.values.len() < limit {
		out.key_bytes += k.len() as u64;
		out.value_bytes += v.len() as u64;
		out.values.push((k, v));
	}
}

impl ReadCommittedTx {
	/// Open a new `READ COMMITTED` transaction over `builder`, returning the transaction and
	/// whether the underlying store is local to the process.
	pub async fn open(
		builder: Arc<Box<dyn TransactionBuilder>>,
		write: TransactionType,
	) -> Result<(Box<dyn Transactable>, bool)> {
		let (read_tx, local) = builder.new_transaction(TransactionType::Read).await?;
		let timestamp_impl = Arc::from(read_tx.timestamp_impl());
		let version_impl = Arc::from(read_tx.version_impl());
		let shared_locked_reads = read_tx.shared_locked_reads();
		let tx = Self {
			builder,
			done: AtomicBool::new(false),
			write: matches!(write, TransactionType::Write),
			timestamp_impl,
			version_impl,
			shared_locked_reads,
			state: RwLock::new(State {
				read_tx: Some(read_tx),
				writes: BTreeMap::new(),
				base_values: BTreeMap::new(),
				undo: Vec::new(),
				savepoints: Vec::new(),
			}),
		};
		Ok((Box::new(tx), local))
	}

	async fn current_val(state: &State, key: &[u8]) -> Result<Option<Val>> {
		if let Some(op) = state.writes.get(key) {
			return Ok(match op {
				WriteOp::Put(v) => Some(v.clone()),
				WriteOp::Del => None,
			});
		}
		let Some(read_tx) = state.read_tx.as_deref() else {
			return Err(Error::TransactionFinished);
		};
		read_tx.get(Key::from(key), None).await
	}

	async fn ensure_base_recorded(state: &mut State, key: &[u8]) -> Result<()> {
		if state.base_values.contains_key(key) {
			return Ok(());
		}
		let Some(read_tx) = state.read_tx.as_deref() else {
			return Err(Error::TransactionFinished);
		};
		let committed = read_tx.get(Key::from(key), None).await?;
		state.record_base(key, committed);
		Ok(())
	}
}

impl Transactable for ReadCommittedTx {
	fn kind(&self) -> &'static str {
		"read_committed"
	}

	fn closed(&self) -> bool {
		self.done.load(Ordering::Acquire)
	}

	fn writeable(&self) -> bool {
		self.write
	}

	fn cancel<'a>(&'a self) -> BoxFut<'a, Result<()>> {
		Box::pin(async move {
			self.done.store(true, Ordering::Release);
			let mut state = self.state.write().await;
			if let Some(read_tx) = state.read_tx.take() {
				let _ = read_tx.cancel().await;
			}
			state.writes.clear();
			state.base_values.clear();
			state.undo.clear();
			state.savepoints.clear();
			Ok(())
		})
	}

	fn commit<'a>(&'a self) -> BoxFut<'a, Result<()>> {
		Box::pin(async move {
			if self.done.swap(true, Ordering::AcqRel) {
				return Err(Error::TransactionFinished);
			}
			let mut state = self.state.write().await;
			if let Some(read_tx) = state.read_tx.take() {
				let _ = read_tx.cancel().await;
			}
			let writes = std::mem::take(&mut state.writes);
			let base_values = std::mem::take(&mut state.base_values);
			state.undo.clear();
			state.savepoints.clear();
			drop(state);

			if writes.is_empty() && base_values.is_empty() {
				return Ok(());
			}
			let (write_tx, _) = self.builder.new_transaction(TransactionType::Write).await?;
			for (key, expected) in &base_values {
				let key = Key::from(key.as_slice());
				// A written key joins the backend's conflict set through its write below; a key
				// only read with `getu` joins it through the backend's own locked read.
				let latest = if writes.contains_key(key.as_slice()) {
					write_tx.get(key, None).await
				} else {
					write_tx.getu(key).await
				};
				match latest {
					Ok(latest) if latest == *expected => {}
					Ok(_) => {
						let _ = write_tx.cancel().await;
						return Err(Error::TransactionConflict(
							"Write conflict: key was modified by another committed transaction"
								.to_owned(),
						));
					}
					Err(err) => {
						let _ = write_tx.cancel().await;
						return Err(err);
					}
				}
			}
			for (key, op) in writes {
				let res = match op {
					WriteOp::Put(val) => write_tx.set(Key::from(key), val).await,
					WriteOp::Del => write_tx.del(Key::from(key)).await,
				};
				if let Err(err) = res {
					let _ = write_tx.cancel().await;
					return Err(err);
				}
			}
			write_tx.commit().await
		})
	}

	fn exists<'a>(&'a self, key: Key<'a>, version: Option<u64>) -> BoxFut<'a, Result<bool>> {
		Box::pin(async move {
			if self.closed() {
				return Err(Error::TransactionFinished);
			}
			let state = self.state.read().await;
			if version.is_none()
				&& let Some(op) = state.writes.get(key.as_slice())
			{
				return Ok(matches!(op, WriteOp::Put(_)));
			}
			let Some(read_tx) = state.read_tx.as_deref() else {
				return Err(Error::TransactionFinished);
			};
			read_tx.exists(key, version).await
		})
	}

	fn get<'a>(&'a self, key: Key<'a>, version: Option<u64>) -> BoxFut<'a, Result<Option<Val>>> {
		Box::pin(async move {
			if self.closed() {
				return Err(Error::TransactionFinished);
			}
			let state = self.state.read().await;
			if version.is_none()
				&& let Some(op) = state.writes.get(key.as_slice())
			{
				return Ok(match op {
					WriteOp::Put(v) => Some(v.clone()),
					WriteOp::Del => None,
				});
			}
			let Some(read_tx) = state.read_tx.as_deref() else {
				return Err(Error::TransactionFinished);
			};
			read_tx.get(key, version).await
		})
	}

	fn getu<'a>(&'a self, key: Key<'a>) -> BoxFut<'a, Result<Option<Val>>> {
		Box::pin(async move {
			if self.closed() {
				return Err(Error::TransactionFinished);
			}
			if !self.writeable() {
				return Err(Error::TransactionReadonly);
			}
			let mut state = self.state.write().await;
			if let Some(op) = state.writes.get(key.as_slice()) {
				return Ok(match op {
					WriteOp::Put(v) => Some(v.clone()),
					WriteOp::Del => None,
				});
			}
			let Some(read_tx) = state.read_tx.as_deref() else {
				return Err(Error::TransactionFinished);
			};
			let val = read_tx.get(key.as_borrowed(), None).await?;
			state.record_base(key.as_slice(), val.clone());
			Ok(val)
		})
	}

	fn set<'a>(&'a self, key: Key<'a>, val: Val) -> BoxFut<'a, Result<()>> {
		Box::pin(async move {
			if self.closed() {
				return Err(Error::TransactionFinished);
			}
			if !self.writeable() {
				return Err(Error::TransactionReadonly);
			}
			let mut state = self.state.write().await;
			Self::ensure_base_recorded(&mut state, key.as_slice()).await?;
			state.write(key.into_vec(), WriteOp::Put(val));
			Ok(())
		})
	}

	fn put<'a>(&'a self, key: Key<'a>, val: Val) -> BoxFut<'a, Result<()>> {
		Box::pin(async move {
			if self.closed() {
				return Err(Error::TransactionFinished);
			}
			if !self.writeable() {
				return Err(Error::TransactionReadonly);
			}
			let mut state = self.state.write().await;
			if Self::current_val(&state, key.as_slice()).await?.is_some() {
				return Err(Error::TransactionKeyAlreadyExists);
			}
			Self::ensure_base_recorded(&mut state, key.as_slice()).await?;
			state.write(key.into_vec(), WriteOp::Put(val));
			Ok(())
		})
	}

	fn putc<'a>(&'a self, key: Key<'a>, val: Val, chk: Option<Val>) -> BoxFut<'a, Result<()>> {
		Box::pin(async move {
			if self.closed() {
				return Err(Error::TransactionFinished);
			}
			if !self.writeable() {
				return Err(Error::TransactionReadonly);
			}
			let mut state = self.state.write().await;
			if Self::current_val(&state, key.as_slice()).await? != chk {
				return Err(Error::TransactionConditionNotMet);
			}
			Self::ensure_base_recorded(&mut state, key.as_slice()).await?;
			state.write(key.into_vec(), WriteOp::Put(val));
			Ok(())
		})
	}

	fn del<'a>(&'a self, key: Key<'a>) -> BoxFut<'a, Result<()>> {
		Box::pin(async move {
			if self.closed() {
				return Err(Error::TransactionFinished);
			}
			if !self.writeable() {
				return Err(Error::TransactionReadonly);
			}
			let mut state = self.state.write().await;
			Self::ensure_base_recorded(&mut state, key.as_slice()).await?;
			state.write(key.into_vec(), WriteOp::Del);
			Ok(())
		})
	}

	fn delc<'a>(&'a self, key: Key<'a>, chk: Option<&'a [u8]>) -> BoxFut<'a, Result<()>> {
		Box::pin(async move {
			if self.closed() {
				return Err(Error::TransactionFinished);
			}
			if !self.writeable() {
				return Err(Error::TransactionReadonly);
			}
			let mut state = self.state.write().await;
			if Self::current_val(&state, key.as_slice()).await?.as_deref() != chk {
				return Err(Error::TransactionConditionNotMet);
			}
			Self::ensure_base_recorded(&mut state, key.as_slice()).await?;
			state.write(key.into_vec(), WriteOp::Del);
			Ok(())
		})
	}

	fn keys<'a>(
		&'a self,
		rng: KeyRange<'a>,
		limit: u32,
		skip: u32,
		version: Option<u64>,
	) -> BoxFut<'a, Result<KeysResult>> {
		Box::pin(async move {
			if self.closed() {
				return Err(Error::TransactionFinished);
			}
			if limit == 0 || rng.start.as_slice() >= rng.end.as_slice() {
				return Ok(KeysResult::default());
			}
			let state = self.state.read().await;
			let Some(read_tx) = state.read_tx.as_deref() else {
				return Err(Error::TransactionFinished);
			};
			if version.is_some() || state.writes.is_empty() {
				return read_tx.keys(rng, limit, skip, version).await;
			}
			let mut overlay = state
				.writes
				.range::<[u8], _>((
					Bound::Included(rng.start.as_slice()),
					Bound::Excluded(rng.end.as_slice()),
				))
				.map(overlay_entry)
				.peekable();
			if overlay.peek().is_none() {
				return read_tx.keys(rng, limit, skip, None).await;
			}

			let mut out = KeysResult::default();
			let mut rem_skip = skip;
			let mut cursor_start = rng.start.as_borrowed().into_static();
			let end = rng.end.as_borrowed().into_static();
			let limit_usize = limit as usize;

			while out.keys.len() < limit_usize && cursor_start.as_slice() < end.as_slice() {
				let batch = ((limit_usize - out.keys.len()).saturating_add(rem_skip as usize))
					.clamp(64, 4096) as u32;
				let chunk = read_tx
					.keys(
						KeyRange {
							start: cursor_start.as_borrowed(),
							end: end.as_borrowed(),
						},
						batch,
						0,
						None,
					)
					.await?
					.keys;
				let exhausted = chunk.len() < batch as usize;
				let last_committed = chunk.last().cloned();

				for ck in chunk {
					while overlay.peek().is_some_and(|(k, _)| *k < ck.as_slice())
						&& out.keys.len() < limit_usize
					{
						if let Some((k, WriteOp::Put(_))) = overlay.next() {
							push_key(&mut out, &mut rem_skip, limit_usize, k.to_vec());
						}
					}
					if out.keys.len() >= limit_usize {
						break;
					}
					if overlay.peek().is_some_and(|(k, _)| *k == ck.as_slice()) {
						if let Some((_, WriteOp::Put(_))) = overlay.next() {
							push_key(&mut out, &mut rem_skip, limit_usize, ck);
						}
					} else {
						push_key(&mut out, &mut rem_skip, limit_usize, ck);
					}
				}
				if exhausted {
					while overlay.peek().is_some() && out.keys.len() < limit_usize {
						if let Some((k, WriteOp::Put(_))) = overlay.next() {
							push_key(&mut out, &mut rem_skip, limit_usize, k.to_vec());
						}
					}
					break;
				}
				if let Some(last) = last_committed {
					cursor_start = Key::from(last).next();
				} else {
					break;
				}
			}
			Ok(out)
		})
	}

	fn keysr<'a>(
		&'a self,
		rng: KeyRange<'a>,
		limit: u32,
		skip: u32,
		version: Option<u64>,
	) -> BoxFut<'a, Result<KeysResult>> {
		Box::pin(async move {
			if self.closed() {
				return Err(Error::TransactionFinished);
			}
			if limit == 0 || rng.start.as_slice() >= rng.end.as_slice() {
				return Ok(KeysResult::default());
			}
			let state = self.state.read().await;
			let Some(read_tx) = state.read_tx.as_deref() else {
				return Err(Error::TransactionFinished);
			};
			if version.is_some() || state.writes.is_empty() {
				return read_tx.keysr(rng, limit, skip, version).await;
			}
			let mut overlay = state
				.writes
				.range::<[u8], _>((
					Bound::Included(rng.start.as_slice()),
					Bound::Excluded(rng.end.as_slice()),
				))
				.rev()
				.map(overlay_entry)
				.peekable();
			if overlay.peek().is_none() {
				return read_tx.keysr(rng, limit, skip, None).await;
			}

			let mut out = KeysResult::default();
			let mut rem_skip = skip;
			let start = rng.start.as_borrowed().into_static();
			let mut cursor_end = rng.end.as_borrowed().into_static();
			let limit_usize = limit as usize;

			while out.keys.len() < limit_usize && start.as_slice() < cursor_end.as_slice() {
				let batch = ((limit_usize - out.keys.len()).saturating_add(rem_skip as usize))
					.clamp(64, 4096) as u32;
				let chunk = read_tx
					.keysr(
						KeyRange {
							start: start.as_borrowed(),
							end: cursor_end.as_borrowed(),
						},
						batch,
						0,
						None,
					)
					.await?
					.keys;
				let exhausted = chunk.len() < batch as usize;
				let last_committed = chunk.last().cloned();

				for ck in chunk {
					while overlay.peek().is_some_and(|(k, _)| *k > ck.as_slice())
						&& out.keys.len() < limit_usize
					{
						if let Some((k, WriteOp::Put(_))) = overlay.next() {
							push_key(&mut out, &mut rem_skip, limit_usize, k.to_vec());
						}
					}
					if out.keys.len() >= limit_usize {
						break;
					}
					if overlay.peek().is_some_and(|(k, _)| *k == ck.as_slice()) {
						if let Some((_, WriteOp::Put(_))) = overlay.next() {
							push_key(&mut out, &mut rem_skip, limit_usize, ck);
						}
					} else {
						push_key(&mut out, &mut rem_skip, limit_usize, ck);
					}
				}
				if exhausted {
					while overlay.peek().is_some() && out.keys.len() < limit_usize {
						if let Some((k, WriteOp::Put(_))) = overlay.next() {
							push_key(&mut out, &mut rem_skip, limit_usize, k.to_vec());
						}
					}
					break;
				}
				if let Some(last) = last_committed {
					cursor_end = Key::from(last);
				} else {
					break;
				}
			}
			Ok(out)
		})
	}

	fn scan<'a>(
		&'a self,
		rng: KeyRange<'a>,
		limit: u32,
		skip: u32,
		version: Option<u64>,
	) -> BoxFut<'a, Result<ScanResult>> {
		Box::pin(async move {
			if self.closed() {
				return Err(Error::TransactionFinished);
			}
			if limit == 0 || rng.start.as_slice() >= rng.end.as_slice() {
				return Ok(ScanResult::default());
			}
			let state = self.state.read().await;
			let Some(read_tx) = state.read_tx.as_deref() else {
				return Err(Error::TransactionFinished);
			};
			if version.is_some() || state.writes.is_empty() {
				return read_tx.scan(rng, limit, skip, version).await;
			}
			let mut overlay = state
				.writes
				.range::<[u8], _>((
					Bound::Included(rng.start.as_slice()),
					Bound::Excluded(rng.end.as_slice()),
				))
				.map(overlay_entry)
				.peekable();
			if overlay.peek().is_none() {
				return read_tx.scan(rng, limit, skip, None).await;
			}

			let mut out = ScanResult::default();
			let mut rem_skip = skip;
			let mut cursor_start = rng.start.as_borrowed().into_static();
			let end = rng.end.as_borrowed().into_static();
			let limit_usize = limit as usize;

			while out.values.len() < limit_usize && cursor_start.as_slice() < end.as_slice() {
				let batch = ((limit_usize - out.values.len()).saturating_add(rem_skip as usize))
					.clamp(64, 4096) as u32;
				let chunk = read_tx
					.scan(
						KeyRange {
							start: cursor_start.as_borrowed(),
							end: end.as_borrowed(),
						},
						batch,
						0,
						None,
					)
					.await?
					.values;
				let exhausted = chunk.len() < batch as usize;
				let last_committed = chunk.last().map(|(k, _)| k.clone());

				for (ck, cv) in chunk {
					while overlay.peek().is_some_and(|(k, _)| *k < ck.as_slice())
						&& out.values.len() < limit_usize
					{
						if let Some((k, WriteOp::Put(v))) = overlay.next() {
							push_val(&mut out, &mut rem_skip, limit_usize, k.to_vec(), v.clone());
						}
					}
					if out.values.len() >= limit_usize {
						break;
					}
					if overlay.peek().is_some_and(|(k, _)| *k == ck.as_slice()) {
						if let Some((_, WriteOp::Put(v))) = overlay.next() {
							push_val(&mut out, &mut rem_skip, limit_usize, ck, v.clone());
						}
					} else {
						push_val(&mut out, &mut rem_skip, limit_usize, ck, cv);
					}
				}
				if exhausted {
					while overlay.peek().is_some() && out.values.len() < limit_usize {
						if let Some((k, WriteOp::Put(v))) = overlay.next() {
							push_val(&mut out, &mut rem_skip, limit_usize, k.to_vec(), v.clone());
						}
					}
					break;
				}
				if let Some(last) = last_committed {
					cursor_start = Key::from(last).next();
				} else {
					break;
				}
			}
			Ok(out)
		})
	}

	fn scanr<'a>(
		&'a self,
		rng: KeyRange<'a>,
		limit: u32,
		skip: u32,
		version: Option<u64>,
	) -> BoxFut<'a, Result<ScanResult>> {
		Box::pin(async move {
			if self.closed() {
				return Err(Error::TransactionFinished);
			}
			if limit == 0 || rng.start.as_slice() >= rng.end.as_slice() {
				return Ok(ScanResult::default());
			}
			let state = self.state.read().await;
			let Some(read_tx) = state.read_tx.as_deref() else {
				return Err(Error::TransactionFinished);
			};
			if version.is_some() || state.writes.is_empty() {
				return read_tx.scanr(rng, limit, skip, version).await;
			}
			let mut overlay = state
				.writes
				.range::<[u8], _>((
					Bound::Included(rng.start.as_slice()),
					Bound::Excluded(rng.end.as_slice()),
				))
				.rev()
				.map(overlay_entry)
				.peekable();
			if overlay.peek().is_none() {
				return read_tx.scanr(rng, limit, skip, None).await;
			}

			let mut out = ScanResult::default();
			let mut rem_skip = skip;
			let start = rng.start.as_borrowed().into_static();
			let mut cursor_end = rng.end.as_borrowed().into_static();
			let limit_usize = limit as usize;

			while out.values.len() < limit_usize && start.as_slice() < cursor_end.as_slice() {
				let batch = ((limit_usize - out.values.len()).saturating_add(rem_skip as usize))
					.clamp(64, 4096) as u32;
				let chunk = read_tx
					.scanr(
						KeyRange {
							start: start.as_borrowed(),
							end: cursor_end.as_borrowed(),
						},
						batch,
						0,
						None,
					)
					.await?
					.values;
				let exhausted = chunk.len() < batch as usize;
				let last_committed = chunk.last().map(|(k, _)| k.clone());

				for (ck, cv) in chunk {
					while overlay.peek().is_some_and(|(k, _)| *k > ck.as_slice())
						&& out.values.len() < limit_usize
					{
						if let Some((k, WriteOp::Put(v))) = overlay.next() {
							push_val(&mut out, &mut rem_skip, limit_usize, k.to_vec(), v.clone());
						}
					}
					if out.values.len() >= limit_usize {
						break;
					}
					if overlay.peek().is_some_and(|(k, _)| *k == ck.as_slice()) {
						if let Some((_, WriteOp::Put(v))) = overlay.next() {
							push_val(&mut out, &mut rem_skip, limit_usize, ck, v.clone());
						}
					} else {
						push_val(&mut out, &mut rem_skip, limit_usize, ck, cv);
					}
				}
				if exhausted {
					while overlay.peek().is_some() && out.values.len() < limit_usize {
						if let Some((k, WriteOp::Put(v))) = overlay.next() {
							push_val(&mut out, &mut rem_skip, limit_usize, k.to_vec(), v.clone());
						}
					}
					break;
				}
				if let Some(last) = last_committed {
					cursor_end = Key::from(last);
				} else {
					break;
				}
			}
			Ok(out)
		})
	}

	fn new_save_point(&self) -> BoxFut<'_, Result<()>> {
		Box::pin(async move {
			if self.closed() {
				return Err(Error::TransactionFinished);
			}
			let mut state = self.state.write().await;
			let mark = state.undo.len();
			state.savepoints.push(mark);
			Ok(())
		})
	}

	fn release_last_save_point(&self) -> BoxFut<'_, Result<()>> {
		Box::pin(async move {
			if self.closed() {
				return Err(Error::TransactionFinished);
			}
			let mut state = self.state.write().await;
			// The released savepoint's changes stay logged for the enclosing one to undo.
			state.savepoints.pop();
			if state.savepoints.is_empty() {
				state.undo.clear();
			}
			Ok(())
		})
	}

	fn rollback_to_save_point(&self) -> BoxFut<'_, Result<()>> {
		Box::pin(async move {
			if self.closed() {
				return Err(Error::TransactionFinished);
			}
			let mut state = self.state.write().await;
			let Some(mark) = state.savepoints.pop() else {
				return Err(Error::NoSavepoint);
			};
			let state = &mut *state;
			for undo in state.undo.drain(mark..).rev() {
				match undo {
					Undo::Write {
						key,
						prev: Some(op),
					} => {
						state.writes.insert(key, op);
					}
					Undo::Write {
						key,
						prev: None,
					} => {
						state.writes.remove(&key);
					}
					Undo::Base {
						key,
					} => {
						state.base_values.remove(&key);
					}
				}
			}
			Ok(())
		})
	}

	fn plain_reads_tracked(&self) -> bool {
		false
	}

	fn shared_locked_reads(&self) -> bool {
		self.shared_locked_reads
	}

	fn timestamp(&self) -> BoxFut<'_, Result<BoxTimeStamp>> {
		Box::pin(async move {
			let state = self.state.read().await;
			let Some(read_tx) = state.read_tx.as_deref() else {
				return Err(Error::TransactionFinished);
			};
			read_tx.timestamp().await
		})
	}

	fn safe_timestamp(&self) -> BoxFut<'_, Result<BoxTimeStamp>> {
		Box::pin(async move {
			let state = self.state.read().await;
			let Some(read_tx) = state.read_tx.as_deref() else {
				return Err(Error::TransactionFinished);
			};
			read_tx.safe_timestamp().await
		})
	}

	fn timestamp_impl(&self) -> BoxTimeStampImpl {
		Box::new(SharedTimeStampImpl(Arc::clone(&self.timestamp_impl)))
	}

	fn version_impl(&self) -> BoxTimeStampImpl {
		Box::new(SharedTimeStampImpl(Arc::clone(&self.version_impl)))
	}

	fn blind_write_conflicts(&self) -> bool {
		true
	}

	fn refresh_read_snapshot(&self) -> BoxFut<'_, Result<bool>> {
		Box::pin(async move {
			if self.closed() {
				return Err(Error::TransactionFinished);
			}
			let mut state = self.state.write().await;
			if let Some(old) = state.read_tx.take() {
				let _ = old.cancel().await;
			}
			let (fresh, _) = self.builder.new_transaction(TransactionType::Read).await?;
			state.read_tx = Some(fresh);
			Ok(true)
		})
	}
}

#[cfg(test)]
mod tests {
	use surrealdb_cnf::ConfigMap;

	use super::*;

	async fn builder() -> Arc<Box<dyn TransactionBuilder>> {
		Arc::new(
			surrealdb_kvs_any::Backends::community()
				.new_transaction_builder("mem://", Default::default(), ConfigMap::default())
				.await
				.unwrap(),
		)
	}

	async fn read_committed(builder: &Arc<Box<dyn TransactionBuilder>>) -> Box<dyn Transactable> {
		ReadCommittedTx::open(Arc::clone(builder), TransactionType::Write).await.unwrap().0
	}

	async fn value(tx: &dyn Transactable, key: &[u8]) -> Option<Val> {
		tx.get(Key::from(key.to_vec()), None).await.unwrap()
	}

	async fn set(tx: &dyn Transactable, key: &[u8], val: &[u8]) {
		tx.set(Key::from(key.to_vec()), val.to_vec()).await.unwrap();
	}

	async fn commit_elsewhere(builder: &Arc<Box<dyn TransactionBuilder>>, key: &[u8], val: &[u8]) {
		let (tx, _) = builder.new_transaction(TransactionType::Write).await.unwrap();
		tx.set(Key::from(key.to_vec()), val.to_vec()).await.unwrap();
		tx.commit().await.unwrap();
	}

	#[tokio::test]
	async fn nested_savepoints_restore_the_overlay_they_opened_over() {
		let builder = builder().await;
		commit_elsewhere(&builder, b"d", b"committed").await;
		let tx = read_committed(&builder).await;
		set(&*tx, b"a", b"1").await;

		tx.new_save_point().await.unwrap();
		set(&*tx, b"a", b"2").await;
		set(&*tx, b"b", b"1").await;

		tx.new_save_point().await.unwrap();
		tx.del(Key::from(b"a".to_vec())).await.unwrap();
		tx.put(Key::from(b"c".to_vec()), b"1".to_vec()).await.unwrap();
		set(&*tx, b"b", b"2").await;
		assert_eq!(tx.getu(Key::from(b"d".to_vec())).await.unwrap(), Some(b"committed".to_vec()));
		assert_eq!(value(&*tx, b"a").await, None);
		tx.rollback_to_save_point().await.unwrap();

		assert_eq!(value(&*tx, b"a").await, Some(b"2".to_vec()));
		assert_eq!(value(&*tx, b"b").await, Some(b"1".to_vec()));
		assert_eq!(value(&*tx, b"c").await, None);
		// The locked read taken inside the rolled-back savepoint is dropped with it, so a commit
		// elsewhere of `d` no longer conflicts with this transaction.
		commit_elsewhere(&builder, b"d", b"changed").await;

		// A released savepoint's changes are undone by the enclosing savepoint's rollback.
		tx.new_save_point().await.unwrap();
		set(&*tx, b"e", b"1").await;
		tx.release_last_save_point().await.unwrap();
		tx.rollback_to_save_point().await.unwrap();
		assert_eq!(value(&*tx, b"a").await, Some(b"1".to_vec()));
		assert_eq!(value(&*tx, b"b").await, None);
		assert_eq!(value(&*tx, b"e").await, None);
		assert!(matches!(tx.rollback_to_save_point().await, Err(Error::NoSavepoint)));

		tx.commit().await.unwrap();
		let (check, _) = builder.new_transaction(TransactionType::Read).await.unwrap();
		assert_eq!(value(&*check, b"a").await, Some(b"1".to_vec()));
		assert_eq!(value(&*check, b"b").await, None);
		assert_eq!(value(&*check, b"d").await, Some(b"changed".to_vec()));
	}

	#[tokio::test]
	async fn a_released_outer_savepoint_keeps_its_writes() {
		let builder = builder().await;
		let tx = read_committed(&builder).await;
		tx.new_save_point().await.unwrap();
		set(&*tx, b"a", b"1").await;
		tx.new_save_point().await.unwrap();
		set(&*tx, b"a", b"2").await;
		tx.release_last_save_point().await.unwrap();
		tx.release_last_save_point().await.unwrap();
		assert_eq!(value(&*tx, b"a").await, Some(b"2".to_vec()));
		tx.commit().await.unwrap();
	}

	#[tokio::test]
	async fn a_locked_read_conflicts_with_a_write_committed_after_it() {
		let builder = builder().await;
		commit_elsewhere(&builder, b"k", b"1").await;
		let tx = read_committed(&builder).await;
		assert_eq!(tx.getu(Key::from(b"k".to_vec())).await.unwrap(), Some(b"1".to_vec()));
		set(&*tx, b"other", b"1").await;
		commit_elsewhere(&builder, b"k", b"2").await;
		assert!(matches!(tx.commit().await, Err(Error::TransactionConflict(_))));
	}

	#[tokio::test]
	async fn locked_reads_of_one_key_do_not_conflict_with_each_other() {
		let builder = builder().await;
		commit_elsewhere(&builder, b"k", b"1").await;
		let first = read_committed(&builder).await;
		let second = read_committed(&builder).await;
		assert!(first.shared_locked_reads());
		first.getu(Key::from(b"k".to_vec())).await.unwrap();
		second.getu(Key::from(b"k".to_vec())).await.unwrap();
		set(&*first, b"a", b"1").await;
		set(&*second, b"b", b"1").await;
		first.commit().await.unwrap();
		second.commit().await.unwrap();
	}

	#[tokio::test]
	async fn the_backends_timestamp_implementations_are_forwarded() {
		let builder = builder().await;
		let tx = read_committed(&builder).await;
		let (backend, _) = builder.new_transaction(TransactionType::Read).await.unwrap();
		let encoded = |ts: BoxTimeStamp| {
			let mut buf = [0u8; surrealdb_kvs::timestamp::MAX_TIMESTAMP_BYTES];
			ts.encode(&mut buf).to_vec()
		};
		assert_eq!(
			encoded(tx.version_impl().earliest()),
			encoded(backend.version_impl().earliest())
		);
		assert_eq!(
			encoded(tx.timestamp_impl().earliest()),
			encoded(backend.timestamp_impl().earliest())
		);
		let stamp = tx.timestamp().await.unwrap();
		let bytes = encoded(stamp);
		assert!(tx.timestamp_impl().decode(&bytes).is_ok());
	}

	#[tokio::test]
	async fn scans_merge_the_overlay_with_the_snapshot() {
		let builder = builder().await;
		for key in [b"a", b"b", b"c", b"d"] {
			commit_elsewhere(&builder, key, b"committed").await;
		}
		let tx = read_committed(&builder).await;
		tx.del(Key::from(b"b".to_vec())).await.unwrap();
		set(&*tx, b"bb", b"mine").await;
		set(&*tx, b"c", b"mine").await;
		set(&*tx, b"e", b"mine").await;
		let range = || KeyRange {
			start: Key::from(b"a".to_vec()),
			end: Key::from(b"z".to_vec()),
		};
		let keys = |res: ScanResult| res.values.into_iter().map(|(k, _)| k).collect::<Vec<_>>();
		assert_eq!(
			keys(tx.scan(range(), 100, 0, None).await.unwrap()),
			vec![b"a".to_vec(), b"bb".to_vec(), b"c".to_vec(), b"d".to_vec(), b"e".to_vec()]
		);
		assert_eq!(
			keys(tx.scan(range(), 2, 1, None).await.unwrap()),
			vec![b"bb".to_vec(), b"c".to_vec()]
		);
		assert_eq!(
			keys(tx.scanr(range(), 3, 0, None).await.unwrap()),
			vec![b"e".to_vec(), b"d".to_vec(), b"c".to_vec()]
		);
		assert_eq!(
			tx.keys(range(), 3, 2, None).await.unwrap().keys,
			vec![b"c".to_vec(), b"d".to_vec(), b"e".to_vec()]
		);
		assert_eq!(
			tx.keysr(range(), 2, 3, None).await.unwrap().keys,
			vec![b"bb".to_vec(), b"a".to_vec()]
		);
		let scanned = tx.scan(range(), 100, 0, None).await.unwrap();
		assert_eq!(scanned.values[2].1, b"mine".to_vec());
		tx.cancel().await.unwrap();
	}
}
