use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::{Arc, Mutex as StdMutex};

use futures::{Stream, StreamExt, stream};
use tokio::sync::Mutex as AsyncMutex;

use crate::exec::memory::{QueryMemory, Reservation};
use crate::fnc::script::fetch::body::StreamItem;
use crate::fnc::script::fetch::{RequestError, SyncStream, control_flow_message};

/// A struct representing a Javascript `ReadableStream`.
pub struct ReadableStream<R>(Pin<Box<dyn Stream<Item = R> + Send + Sync>>);

impl<R> ReadableStream<R> {
	pub fn new<S: Stream<Item = R> + Send + Sync + 'static>(stream: S) -> Self {
		ReadableStream::new_box(Box::pin(stream))
	}

	pub fn new_box(stream: Pin<Box<dyn Stream<Item = R> + Send + Sync>>) -> Self {
		ReadableStream(stream)
	}
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum BranchSide {
	A,
	B,
}

struct TeeQueues {
	queue_a: VecDeque<StreamItem>,
	queue_b: VecDeque<StreamItem>,
	bytes_a: u64,
	bytes_b: u64,
	alive_a: bool,
	alive_b: bool,
	total_emitted_bytes: u64,
	max_bytes: u64,
	upstream_done: bool,
	reservation: Reservation,
}

impl TeeQueues {
	fn new(max_bytes: u64, memory: Option<Arc<QueryMemory>>) -> Self {
		let reservation = match &memory {
			Some(mem) => mem.pinned_reservation(),
			None => Reservation::unbounded(),
		};
		Self {
			queue_a: VecDeque::new(),
			queue_b: VecDeque::new(),
			bytes_a: 0,
			bytes_b: 0,
			alive_a: true,
			alive_b: true,
			total_emitted_bytes: 0,
			max_bytes,
			upstream_done: false,
			reservation,
		}
	}

	fn held_bytes(&self) -> usize {
		let payload = self.bytes_a.saturating_add(self.bytes_b) as usize;
		let items = self.queue_a.len().saturating_add(self.queue_b.len());
		payload.saturating_add(items.saturating_mul(std::mem::size_of::<StreamItem>()))
	}

	fn sync_reservation_shrink(&mut self) {
		let held = self.held_bytes();
		let _ = self.reservation.settle(held);
	}

	fn pop(&mut self, side: BranchSide) -> Option<StreamItem> {
		let (queue, bytes) = match side {
			BranchSide::A => (&mut self.queue_a, &mut self.bytes_a),
			BranchSide::B => (&mut self.queue_b, &mut self.bytes_b),
		};
		let item = queue.pop_front()?;
		if let Ok(ref chunk) = item {
			*bytes = bytes.saturating_sub(chunk.len() as u64);
		}
		self.sync_reservation_shrink();
		Some(item)
	}

	fn other_alive(&self, side: BranchSide) -> bool {
		match side {
			BranchSide::A => self.alive_b,
			BranchSide::B => self.alive_a,
		}
	}

	fn push_error_other(&mut self, side: BranchSide, err: RequestError) {
		if !self.other_alive(side) {
			return;
		}
		match side {
			BranchSide::A => self.queue_b.push_back(Err(err)),
			BranchSide::B => self.queue_a.push_back(Err(err)),
		}
	}

	/// Processes an item pulled from `upstream` by `side`.
	/// Returns `None` only when `item` is an empty `Ok` chunk that should be skipped.
	fn accept_item(&mut self, side: BranchSide, item: StreamItem) -> Option<StreamItem> {
		match item {
			Ok(chunk) => {
				if chunk.is_empty() {
					return None;
				}
				let len = chunk.len() as u64;
				let next_total = self.total_emitted_bytes.saturating_add(len);
				if next_total > self.max_bytes {
					let err = RequestError::ResponseTooLarge {
						actual: None,
						max_bytes: self.max_bytes,
					};
					self.upstream_done = true;
					self.push_error_other(side, err.clone());
					return Some(Err(err));
				}

				if self.other_alive(side) {
					let prev_held = self.held_bytes();
					let next_payload =
						self.bytes_a.saturating_add(self.bytes_b).saturating_add(len) as usize;
					let next_items =
						self.queue_a.len().saturating_add(self.queue_b.len()).saturating_add(1);
					let next_held = next_payload.saturating_add(
						next_items.saturating_mul(std::mem::size_of::<StreamItem>()),
					);
					let _ = self.reservation.settle(next_held);
					if let Err(cf) = self.reservation.insist_now() {
						let _ = self.reservation.settle(prev_held);
						let err = RequestError::MemoryExceeded(control_flow_message(cf));
						self.upstream_done = true;
						self.push_error_other(side, err.clone());
						return Some(Err(err));
					}
					match side {
						BranchSide::A => {
							self.bytes_b = self.bytes_b.saturating_add(len);
							self.queue_b.push_back(Ok(chunk.clone()));
						}
						BranchSide::B => {
							self.bytes_a = self.bytes_a.saturating_add(len);
							self.queue_a.push_back(Ok(chunk.clone()));
						}
					}
				}

				self.total_emitted_bytes = next_total;
				Some(Ok(chunk))
			}
			Err(err) => {
				self.upstream_done = true;
				self.push_error_other(side, err.clone());
				Some(Err(err))
			}
		}
	}

	fn mark_dropped(&mut self, side: BranchSide) -> bool {
		match side {
			BranchSide::A => {
				self.alive_a = false;
				self.queue_a.clear();
				self.bytes_a = 0;
			}
			BranchSide::B => {
				self.alive_b = false;
				self.queue_b.clear();
				self.bytes_b = 0;
			}
		}
		self.sync_reservation_shrink();
		!self.alive_a && !self.alive_b
	}
}

struct SharedTee {
	upstream: AsyncMutex<Option<ReadableStream<StreamItem>>>,
	queues: StdMutex<TeeQueues>,
}

struct TeeBranchHandle {
	shared: Arc<SharedTee>,
	side: BranchSide,
}

impl Drop for TeeBranchHandle {
	fn drop(&mut self) {
		let both_dead = {
			let mut q = self.shared.queues.lock().unwrap_or_else(|e| e.into_inner());
			q.mark_dropped(self.side)
		};
		if both_dead && let Ok(mut upstream) = self.shared.upstream.try_lock() {
			*upstream = None;
		}
	}
}

async fn next_branch_item(shared: &SharedTee, side: BranchSide) -> Option<StreamItem> {
	loop {
		{
			let mut q = shared.queues.lock().unwrap_or_else(|e| e.into_inner());
			if let Some(item) = q.pop(side) {
				return Some(item);
			}
			if q.upstream_done {
				return None;
			}
		}

		let mut upstream_guard = shared.upstream.lock().await;

		{
			let mut q = shared.queues.lock().unwrap_or_else(|e| e.into_inner());
			if let Some(item) = q.pop(side) {
				return Some(item);
			}
			if q.upstream_done {
				*upstream_guard = None;
				return None;
			}
		}

		let polled = match upstream_guard.as_mut() {
			Some(stream) => stream.next().await,
			None => None,
		};

		match polled {
			Some(item) => {
				let accepted = {
					let mut q = shared.queues.lock().unwrap_or_else(|e| e.into_inner());
					let out = q.accept_item(side, item);
					if q.upstream_done {
						*upstream_guard = None;
					}
					out
				};
				drop(upstream_guard);
				match accepted {
					Some(out) => return Some(out),
					None => {
						yield_now!();
					}
				}
			}
			None => {
				let mut q = shared.queues.lock().unwrap_or_else(|e| e.into_inner());
				q.upstream_done = true;
				*upstream_guard = None;
				return None;
			}
		}
	}
}

fn branch_stream(shared: Arc<SharedTee>, side: BranchSide) -> ReadableStream<StreamItem> {
	let handle = TeeBranchHandle {
		shared,
		side,
	};
	let unfolded = Box::pin(stream::unfold(handle, |handle| async move {
		let item = next_branch_item(&handle.shared, handle.side).await?;
		Some((item, handle))
	}));
	ReadableStream::new(SyncStream::new(unfolded))
}

impl ReadableStream<StreamItem> {
	/// Splits this byte stream into two pull-driven branches sharing a bounded
	/// byte budget (`max_bytes`) and optional query memory accounting.
	///
	/// Unlike eager unbounded channel pumping, chunks are pulled from the
	/// underlying stream only when a branch is polled, dropped branches release
	/// their queued chunks immediately, sequential reads (`await r1.text();
	/// await r2.text();`) never deadlock for bodies `<= max_bytes`, and streams
	/// exceeding `max_bytes` fail both branches promptly without unbounded buffering.
	pub(crate) fn tee(
		&mut self,
		max_bytes: u64,
		memory: Option<Arc<QueryMemory>>,
	) -> ReadableStream<StreamItem> {
		let placeholder = ReadableStream::new(stream::empty());
		let old_stream = std::mem::replace(&mut self.0, placeholder.0);
		let shared = Arc::new(SharedTee {
			upstream: AsyncMutex::new(Some(ReadableStream(old_stream))),
			queues: StdMutex::new(TeeQueues::new(max_bytes, memory)),
		});
		let branch_a = branch_stream(Arc::clone(&shared), BranchSide::A);
		let branch_b = branch_stream(shared, BranchSide::B);
		self.0 = branch_a.0;
		branch_b
	}
}

impl<R> Stream for ReadableStream<R> {
	type Item = R;

	fn poll_next(
		mut self: Pin<&mut Self>,
		cx: &mut std::task::Context,
	) -> std::task::Poll<Option<Self::Item>> {
		self.0.poll_next_unpin(cx)
	}
}

#[cfg(test)]
mod tests {
	use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
	use std::time::Duration;

	use bytes::Bytes;

	use super::*;
	use crate::exec::memory::{FairGovernor, MemoryGovernor, MemoryHost, MemorySettings};

	fn test_query_memory(max_bytes: usize) -> Arc<QueryMemory> {
		let governor = Arc::new(FairGovernor::new(max_bytes.max(1024)));
		let host = MemoryHost {
			governor: governor as Arc<dyn MemoryGovernor>,
			store: None,
			settings: MemorySettings {
				floor: 64,
				fan_in: 2,
				chunk: 64,
				wait: Duration::from_millis(10),
				max: max_bytes,
			},
		};
		host.query()
	}

	#[tokio::test]
	async fn tee_sequential_drain_many_chunks_does_not_deadlock() {
		let chunks: Vec<StreamItem> = (0..64u8).map(|i| Ok(Bytes::from(vec![i; 16]))).collect();
		let mut stream_a = ReadableStream::new(stream::iter(chunks));
		let memory = test_query_memory(64 * 1024);
		let mut stream_b = stream_a.tee(64 * 16, Some(Arc::clone(&memory)));

		let mut collected_a = Vec::new();
		while let Some(item) = stream_a.next().await {
			collected_a.extend_from_slice(&item.expect("branch A chunk should succeed"));
		}
		assert_eq!(collected_a.len(), 64 * 16);
		// Branch B still holds all queued items until drained.
		assert!(memory.pinned() >= 64 * 16);

		let mut collected_b = Vec::new();
		while let Some(item) = stream_b.next().await {
			collected_b.extend_from_slice(&item.expect("branch B chunk should succeed"));
		}
		assert_eq!(collected_a, collected_b);
		drop(stream_a);
		drop(stream_b);
		assert_eq!(memory.pinned(), 0);
	}

	#[tokio::test]
	async fn tee_dropped_branch_releases_queued_chunks_and_memory() {
		let chunks: Vec<StreamItem> = (0..32u8).map(|i| Ok(Bytes::from(vec![i; 32]))).collect();
		let mut stream_a = ReadableStream::new(stream::iter(chunks));
		let memory = test_query_memory(64 * 1024);
		let stream_b = stream_a.tee(2048, Some(Arc::clone(&memory)));

		// Read half of branch A so chunks queue up in branch B, then drop branch B.
		for _ in 0..16 {
			let chunk = stream_a.next().await.unwrap().unwrap();
			assert_eq!(chunk.len(), 32);
		}
		assert!(memory.pinned() >= 16 * 32);
		drop(stream_b);
		assert_eq!(memory.pinned(), 0);

		// Remaining chunks on branch A drain without queuing anything for dropped branch B.
		let mut remaining = 0usize;
		while let Some(item) = stream_a.next().await {
			remaining += item.unwrap().len();
			assert_eq!(memory.pinned(), 0);
		}
		assert_eq!(remaining, 16 * 32);
	}

	#[tokio::test]
	async fn tee_exceeding_max_bytes_errors_both_branches_and_drops_upstream() {
		struct DropProbe(Arc<AtomicBool>);
		impl Drop for DropProbe {
			fn drop(&mut self) {
				self.0.store(true, Ordering::SeqCst);
			}
		}

		let dropped = Arc::new(AtomicBool::new(false));
		let pulled = Arc::new(AtomicUsize::new(0));
		let probe = DropProbe(Arc::clone(&dropped));
		let pulled_clone = Arc::clone(&pulled);

		let upstream = stream::unfold((0usize, probe), move |(idx, probe)| {
			let pulled_clone = Arc::clone(&pulled_clone);
			async move {
				if idx >= 100 {
					return None;
				}
				pulled_clone.fetch_add(1, Ordering::SeqCst);
				Some((Ok(Bytes::from(vec![b'x'; 50])), (idx + 1, probe)))
			}
		});

		let mut stream_a = ReadableStream::new(SyncStream::new(Box::pin(upstream)));
		let mut stream_b = stream_a.tee(120, None);

		// First two 50-byte chunks (100 <= 120) succeed; third chunk (150 > 120) errors.
		assert_eq!(stream_a.next().await.unwrap().unwrap().len(), 50);
		assert_eq!(stream_a.next().await.unwrap().unwrap().len(), 50);
		let err_a = stream_a.next().await.unwrap().unwrap_err();
		assert!(matches!(
			err_a,
			RequestError::ResponseTooLarge {
				actual: None,
				max_bytes: 120
			}
		));
		assert!(stream_a.next().await.is_none());

		// Upstream was dropped immediately at chunk 3 instead of reading all 100 chunks.
		assert_eq!(pulled.load(Ordering::SeqCst), 3);
		assert!(dropped.load(Ordering::SeqCst));

		// Branch B sees the two valid chunks followed by the same ResponseTooLarge error,
		// never silently truncated EOF.
		assert_eq!(stream_b.next().await.unwrap().unwrap().len(), 50);
		assert_eq!(stream_b.next().await.unwrap().unwrap().len(), 50);
		let err_b = stream_b.next().await.unwrap().unwrap_err();
		assert!(matches!(
			err_b,
			RequestError::ResponseTooLarge {
				actual: None,
				max_bytes: 120
			}
		));
		assert!(stream_b.next().await.is_none());
	}

	#[tokio::test]
	async fn tee_exceeding_query_memory_errors_both_branches() {
		let chunks: Vec<StreamItem> = (0..10u8).map(|_| Ok(Bytes::from(vec![b'a'; 128]))).collect();
		let mut stream_a = ReadableStream::new(stream::iter(chunks));
		let memory = test_query_memory(300);
		let mut stream_b = stream_a.tee(10_000, Some(Arc::clone(&memory)));

		let mut saw_mem_err_a = false;
		while let Some(item) = stream_a.next().await {
			if let Err(RequestError::MemoryExceeded(_)) = item {
				saw_mem_err_a = true;
				break;
			}
		}
		assert!(saw_mem_err_a, "expected MemoryExceeded on branch A");

		let mut saw_mem_err_b = false;
		while let Some(item) = stream_b.next().await {
			if let Err(RequestError::MemoryExceeded(_)) = item {
				saw_mem_err_b = true;
				break;
			}
		}
		assert!(saw_mem_err_b, "expected MemoryExceeded on branch B");
	}
}
