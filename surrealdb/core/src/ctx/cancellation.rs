#![cfg(feature = "scripting")]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use web_time::Instant;

use crate::ctx::QueryDeadline;

/// A 'static view into the cancellation status of a Context.
#[derive(Clone, Debug, Default)]
pub struct Cancellation {
	deadline: Option<Instant>,
	query_deadline: Option<Arc<QueryDeadline>>,
	cancellations: Vec<Arc<AtomicBool>>,
}

impl Cancellation {
	pub fn new(
		deadline: Option<Instant>,
		query_deadline: Option<Arc<QueryDeadline>>,
		cancellations: Vec<Arc<AtomicBool>>,
	) -> Cancellation {
		Self {
			deadline,
			query_deadline,
			cancellations,
		}
	}

	pub fn is_done(&self) -> bool {
		if self.cancellations.iter().any(|c| c.load(Ordering::Relaxed)) {
			return true;
		}
		if self.deadline.is_none() && !self.query_deadline.as_ref().is_some_and(|qd| qd.is_armed())
		{
			return false;
		}
		let now = Instant::now();
		self.deadline.is_some_and(|d| d <= now)
			|| self.query_deadline.as_ref().and_then(|qd| qd.get()).is_some_and(|(d, _)| d <= now)
	}
}
