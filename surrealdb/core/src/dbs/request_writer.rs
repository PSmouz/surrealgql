//! The writer fence a request holds on a transaction its caller owns.
//!
//! A transaction its caller owns (RPC/SDK) outlives each request that writes into it, so a
//! request cut short part-way through its statements must not leave part of its change
//! committable. [`RequestWriter`] holds the transaction's writer fence
//! ([`Transaction::arm_writer`]) from the first statement of the request that may write until
//! the request's last statement has returned and been judged, and [`RunningRequest`] refuses the
//! transaction's commit ([`Transaction::poison_failed_statement`]) when the request ends any other
//! way while the fence is held: dropped part-way, during a statement or between two, or abandoned
//! because its consumer went away.
//!
//! A statement may write where its classification says so ([`TopLevelStatement::read_only`]),
//! or where it runs a closure value whose body may write: a closure handed to a builtin through a
//! parameter or a field (`array::map([0], $f)`), whose body the statement's text does not show.
//! The invocation arms the fence then ([`RequestWriter::arm_late`]), before the body runs, so the
//! body's writes are covered as a classified statement's are.
//!
//! [`TopLevelStatement::read_only`]: crate::dbs::TopLevelStatement

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use anyhow::Result;

use crate::kvs::Transaction;
use crate::kvs::tx::WriterArm;

/// The writer fence one request holds on a transaction its caller owns, shared by every context
/// the request's statements run in ([`crate::ctx::Context::request_writer`]).
pub(crate) struct RequestWriter {
	tx: Arc<Transaction>,
	/// Whether the request holds the transaction's writer fence, and whether it has ended. Read
	/// and written under one lock, so the fence is armed at most once and never after the request
	/// has released it.
	fence: parking_lot::Mutex<Fence>,
	/// Whether the statement running now may write: classified so, or one that has run a closure
	/// whose body may write. Set under the `fence` lock once the fence is held, and cleared under
	/// it when the request ends, so it is never set while the request has ended. Read without the
	/// lock only to judge the statement once it has returned; whether a worker may write is
	/// decided under the lock ([`Self::arm_late`]).
	statement_writes: AtomicBool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Fence {
	/// No statement of the request has needed the fence yet.
	Unarmed,
	/// The request holds the fence.
	Armed,
	/// The request has ended. A context that outlives it is refused the fence.
	Ended,
}

impl RequestWriter {
	pub(crate) fn new(tx: Arc<Transaction>) -> Arc<Self> {
		Arc::new(Self {
			tx,
			fence: parking_lot::Mutex::new(Fence::Unarmed),
			statement_writes: AtomicBool::new(false),
		})
	}

	/// Holds the fence, failing with [`surrealdb_kvs::Error::TransactionFinished`] once the
	/// transaction's commit or cancel has begun, or once the request has ended: a context that
	/// outlives the request holds no fence, so it may not write.
	///
	/// Called with the `fence` lock held, so the answer stands until the caller releases it.
	fn arm(&self, fence: &mut Fence) -> Result<()> {
		match *fence {
			Fence::Unarmed => {
				self.tx.arm_writer()?;
				*fence = Fence::Armed;
			}
			Fence::Armed => {}
			Fence::Ended => return Err(surrealdb_kvs::Error::TransactionFinished.into()),
		}
		Ok(())
	}

	/// Begins a statement that may write, as its classification says: the fence is held before it
	/// runs.
	fn begin_statement(&self, may_write: bool) -> Result<()> {
		let mut fence = self.fence.lock();
		self.statement_writes.store(false, Ordering::Release);
		if may_write {
			self.arm(&mut fence)?;
			self.statement_writes.store(true, Ordering::Release);
		}
		Ok(())
	}

	/// Holds the fence for a statement that is about to run a closure whose body may write, which
	/// its classification did not see, and judges the statement as one that may write from now on.
	/// Refused with [`surrealdb_kvs::Error::TransactionFinished`] once the transaction's commit or
	/// cancel has begun, so the body does not run.
	///
	/// Decided under the `fence` lock on every invocation, the statement's workers included: a
	/// worker that finds the request ended is refused, however long it was descheduled after an
	/// earlier invocation of the same statement found the fence held.
	///
	/// The returned arm is held until the body stops. A worker the request abandons runs on until
	/// its task is dropped, after the request has ended and released the fence: while the arm is
	/// held, a commit or cancel begun meanwhile persists nothing and refuses the body's writes, and
	/// the cancel runs only once the arm is dropped ([`Transaction::arm_writer_held`]).
	pub(crate) fn arm_late(&self) -> Result<WriterArm> {
		let mut fence = self.fence.lock();
		self.arm(&mut fence)?;
		let arm = self.tx.arm_writer_held()?;
		self.statement_writes.store(true, Ordering::Release);
		Ok(arm)
	}

	/// Whether the statement running now may write.
	fn statement_writes(&self) -> bool {
		self.statement_writes.load(Ordering::Acquire)
	}

	/// Ends the request, refusing the transaction's commit first where `poison` and the fence is
	/// held. The fence is released last, so a commit let through by the release reads the poison.
	/// Once ended, it changes nothing.
	fn end(&self, poison: bool) {
		let mut fence = self.fence.lock();
		if *fence == Fence::Armed {
			if poison {
				self.tx.poison_failed_statement();
			}
			self.tx.disarm_writer();
		}
		*fence = Fence::Ended;
		// A statement still running is judged as one that cannot write from here on. A late arm
		// it makes is refused by the fence.
		self.statement_writes.store(false, Ordering::Release);
	}
}

/// The guard of a request running on a transaction its caller owns. Dropped before
/// [`Self::finish`], with the fence held, it refuses the transaction's commit.
pub(crate) struct RunningRequest {
	writer: Arc<RequestWriter>,
}

impl RunningRequest {
	pub(crate) fn new(writer: Arc<RequestWriter>) -> Self {
		Self {
			writer,
		}
	}

	/// Begins a statement, holding the fence first where `may_write`: refused with
	/// [`surrealdb_kvs::Error::TransactionFinished`] once the transaction's commit or cancel has
	/// begun, so the statement must not run.
	pub(crate) fn begin_statement(&self, may_write: bool) -> Result<()> {
		self.writer.begin_statement(may_write)
	}

	/// Whether the statement running now may write: classified so, or one that ran a closure whose
	/// body may write ([`RequestWriter::arm_late`]).
	pub(crate) fn statement_writes(&self) -> bool {
		self.writer.statement_writes()
	}

	/// Ends a request whose every statement returned and was judged, releasing the fence. The
	/// drop that follows finds the request ended and refuses nothing.
	pub(crate) fn finish(self) {
		self.writer.end(false);
	}
}

impl Drop for RunningRequest {
	fn drop(&mut self) {
		self.writer.end(true);
	}
}

#[cfg(test)]
mod tests {
	#![allow(clippy::unwrap_used)]

	use std::sync::Arc;
	use std::sync::atomic::Ordering;

	use surrealdb_kvs::Key;
	use surrealdb_kvs::TransactionType::Write;

	use super::{RequestWriter, RunningRequest};
	use crate::kvs::Datastore;

	/// A worker of a statement whose closure arm already held the fence, which arms again once the
	/// request has ended, is refused, whatever it read of the statement before: the answer is the
	/// fence's, read under its lock.
	#[tokio::test]
	async fn a_late_arm_once_the_request_has_ended_is_refused() {
		let ds = Datastore::builder()
			.without_maintenance_tasks()
			.build_with_path("memory")
			.await
			.unwrap();
		let tx = ds.transaction(Write).await.unwrap();
		let writer = RequestWriter::new(Arc::clone(&tx));
		let request = RunningRequest::new(Arc::clone(&writer));
		request.begin_statement(false).unwrap();
		drop(writer.arm_late().unwrap());
		assert!(request.statement_writes());
		drop(request);
		// What a worker descheduled since an earlier arm of the statement would have read.
		writer.statement_writes.store(true, Ordering::Release);
		assert!(writer.arm_late().is_err());
		tx.cancel().await.unwrap();
	}

	/// A closure body still running once its request has ended, as on a worker the request
	/// abandoned, holds its arm: a cancel sent meanwhile persists nothing, refuses the body's
	/// writes, and runs only once the body drops its arm.
	#[tokio::test]
	async fn a_body_running_past_its_request_holds_back_the_cancel() {
		let ds = Datastore::builder()
			.without_maintenance_tasks()
			.build_with_path("memory")
			.await
			.unwrap();
		let tx = ds.transaction(Write).await.unwrap();
		let writer = RequestWriter::new(Arc::clone(&tx));
		let request = RunningRequest::new(Arc::clone(&writer));
		request.begin_statement(false).unwrap();
		let arm = writer.arm_late().unwrap();
		drop(request);
		tx.cancel().await.unwrap();
		assert!(!tx.closed(), "the cancel waits for the body's arm");
		let refused = tx.set(Key::from(b"/late".to_vec()), b"x".to_vec()).await.unwrap_err();
		assert!(
			matches!(
				refused.downcast_ref::<surrealdb_kvs::Error>(),
				Some(surrealdb_kvs::Error::TransactionFinished)
			),
			"{refused:#}"
		);
		drop(arm);
		let finished = tx.cancel().await.unwrap_err();
		assert!(
			matches!(
				finished.downcast_ref::<surrealdb_kvs::Error>(),
				Some(surrealdb_kvs::Error::TransactionFinished)
			),
			"{finished:#}"
		);
		assert!(tx.closed());
	}
}
