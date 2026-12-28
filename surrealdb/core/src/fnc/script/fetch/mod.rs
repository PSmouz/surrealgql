use std::error::Error;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::result::Result as StdResult;
use std::sync::{Arc, Mutex};
use std::task::{Context as TaskContext, Poll};
use std::time::Duration;

use futures::{Stream, StreamExt};
use js::{Class, Ctx, Exception, Result};
use tokio_util::sync::CancellationToken;
use web_time::Instant;

mod body;
mod classes;
mod func;
mod stream;
mod util;

use classes::{Blob, FormData, Headers, Request, Response};
use func::js_fetch;

use crate::ctx::cancellation::Cancellation;
use crate::exec::memory::QueryMemory;
use crate::expr::ControlFlow;
use crate::fnc::script::modules::surrealdb::query::QueryContext;

/// Converts a [`ControlFlow`] error from the memory governor into a displayable message.
pub(crate) fn control_flow_message(cf: ControlFlow) -> String {
	match cf {
		ControlFlow::Err(e) => e.to_string(),
		ControlFlow::Break | ControlFlow::Continue | ControlFlow::Return(_) => {
			crate::exec::Error::InvalidControlFlow.to_string()
		}
	}
}

// Annoyingly errors aren't clone,
// But with how we implement streams RequestError must be clone.
/// Error returned by the request or response body stream.
#[derive(Debug, Clone)]
pub enum RequestError {
	Reqwest(Arc<reqwest::Error>),
	ResponseTooLarge {
		actual: Option<u64>,
		max_bytes: u64,
	},
	TimedOut,
	Cancelled,
	MemoryExceeded(String),
}

impl fmt::Display for RequestError {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			RequestError::Reqwest(e) => write!(f, "request error: {e}"),
			RequestError::ResponseTooLarge {
				actual: Some(len),
				max_bytes,
			} => {
				write!(f, "HTTP response body of {len} bytes exceeds the {max_bytes} byte limit")
			}
			RequestError::ResponseTooLarge {
				actual: None,
				max_bytes,
			} => write!(f, "HTTP response body exceeds the {max_bytes} byte limit"),
			RequestError::TimedOut => write!(f, "HTTP request timed out"),
			RequestError::Cancelled => write!(f, "HTTP request was cancelled"),
			RequestError::MemoryExceeded(msg) => write!(f, "{msg}"),
		}
	}
}

impl RequestError {
	pub(crate) fn into_js_exception(self, ctx: &Ctx<'_>) -> js::Error {
		match self {
			RequestError::Reqwest(e) => Exception::throw_type(ctx, &format!("stream failed: {e}")),
			RequestError::ResponseTooLarge {
				..
			}
			| RequestError::TimedOut
			| RequestError::Cancelled
			| RequestError::MemoryExceeded(_) => Exception::throw_type(ctx, &self.to_string()),
		}
	}
}

impl Error for RequestError {}

/// Execution limits, deadline, cancellation, and query memory accounting
/// propagated from the active query/script context into `fetch()` and its
/// response body streams.
#[derive(Clone)]
pub(crate) struct FetchGuard {
	pub max_bytes: u64,
	pub deadline: Option<Instant>,
	pub script_deadline: Option<Instant>,
	pub script_timed_out: Option<Arc<Mutex<bool>>>,
	pub cancellation: Cancellation,
	pub cancel_token: Option<CancellationToken>,
	pub memory: Option<Arc<QueryMemory>>,
}

impl Default for FetchGuard {
	fn default() -> Self {
		Self {
			max_bytes: crate::fnc::util::http::MAX_HTTP_RESPONSE_BYTES,
			deadline: None,
			script_deadline: None,
			script_timed_out: None,
			cancellation: Cancellation::default(),
			cancel_token: None,
			memory: None,
		}
	}
}

impl FetchGuard {
	pub(crate) fn from_query_context(query_ctx: &QueryContext<'_>) -> Self {
		let ctx = query_ctx.context;
		#[cfg(test)]
		let max_bytes = ctx.config.script.max_fetch_response_bytes;
		#[cfg(not(test))]
		let max_bytes = crate::fnc::util::http::MAX_HTTP_RESPONSE_BYTES;

		let now = Instant::now();
		let ctx_deadline = ctx.timeout().and_then(|rem| now.checked_add(rem));
		let script_deadline = query_ctx.script_deadline.deadline;
		let deadline = match (ctx_deadline, script_deadline) {
			(Some(a), Some(b)) => Some(a.min(b)),
			(Some(a), None) => Some(a),
			(None, Some(b)) => Some(b),
			(None, None) => None,
		};

		Self {
			max_bytes,
			deadline,
			script_deadline,
			script_timed_out: Some(Arc::clone(&query_ctx.script_deadline.tripped)),
			cancellation: ctx.cancellation(),
			cancel_token: ctx.cancel_token(),
			memory: ctx.memory().cloned(),
		}
	}

	fn note_timeout(&self) -> RequestError {
		if self.script_deadline.is_some_and(|d| Instant::now() >= d)
			&& let Some(flag) = &self.script_timed_out
		{
			*flag.lock().unwrap_or_else(|e| e.into_inner()) = true;
		}
		RequestError::TimedOut
	}

	fn classify_interruption(&self) -> RequestError {
		if self.deadline.is_some_and(|d| Instant::now() >= d) {
			self.note_timeout()
		} else {
			RequestError::Cancelled
		}
	}

	pub(crate) fn check_active(&self) -> StdResult<(), RequestError> {
		if let Some(deadline) = self.deadline
			&& Instant::now() >= deadline
		{
			return Err(self.note_timeout());
		}
		if self.cancel_token.as_ref().is_some_and(CancellationToken::is_cancelled) {
			return Err(RequestError::Cancelled);
		}
		if self.cancellation.is_done() {
			return Err(self.classify_interruption());
		}
		Ok(())
	}

	/// Runs `fut` bounded by the active query/script deadline and cancellation.
	pub(crate) async fn run<F, T>(&self, fut: F) -> StdResult<T, RequestError>
	where
		F: Future<Output = T>,
	{
		self.check_active()?;

		let poll_cancel = async {
			loop {
				if let Some(token) = &self.cancel_token {
					tokio::select! {
						_ = token.cancelled() => break,
						_ = common::time::sleep(Duration::from_millis(50)) => {}
					}
				} else {
					common::time::sleep(Duration::from_millis(50)).await;
				}
				if self.cancellation.is_done() {
					break;
				}
			}
		};

		let raced = async {
			tokio::select! {
				biased;
				_ = poll_cancel => Err(self.classify_interruption()),
				out = fut => Ok(out),
			}
		};

		match self.deadline {
			Some(deadline) => {
				let remaining = deadline.saturating_duration_since(Instant::now());
				if remaining.is_zero() {
					return Err(self.note_timeout());
				}
				match common::time::timeout(remaining, raced).await {
					Ok(res) => res,
					Err(_elapsed) => Err(self.note_timeout()),
				}
			}
			None => raced.await,
		}
	}
}

/// Wraps a `Send + Unpin` stream in a `Mutex` so it satisfies `Sync` with zero
/// locking overhead (`Mutex::get_mut` uses `&mut self` directly).
pub(crate) struct SyncStream<S>(Mutex<S>);

impl<S> SyncStream<S> {
	pub(crate) fn new(stream: S) -> Self {
		Self(Mutex::new(stream))
	}
}

impl<S: Stream + Unpin> Stream for SyncStream<S> {
	type Item = S::Item;

	fn poll_next(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Option<Self::Item>> {
		self.get_mut().0.get_mut().unwrap_or_else(|e| e.into_inner()).poll_next_unpin(cx)
	}
}

/// Register the fetch types in the context.
pub fn register(ctx: &Ctx<'_>) -> Result<()> {
	let globals = ctx.globals();
	globals.set("fetch", js_fetch)?;
	Class::<Response>::define(&globals)?;
	Class::<Request>::define(&globals)?;
	Class::<Blob>::define(&globals)?;
	Class::<FormData>::define(&globals)?;
	Class::<Headers>::define(&globals)?;

	Ok(())
}

#[cfg(test)]
mod test {
	use js::Function;

	macro_rules! create_test_context{
		($ctx:ident => { $($t:tt)* }) => {
			async {

				let rt = js::AsyncRuntime::new().unwrap();
				let ctx = js::AsyncContext::full(&rt).await.unwrap();

				ctx.async_with(async |$ctx| {
					crate::fnc::script::fetch::register(&$ctx).unwrap();

					$ctx.eval::<(),_>(r"
					globalThis.assert = (arg, text) => {
						if (!arg) {
							throw new Error('assertion failed ' + (text ? text : ''))
						}
					};
					assert.eq = (a,b, text) => {
						if(a != b){
							throw new Error(`assertion failed, '${a}' != '${b}'` + (text ? text : ''))
						}
					};
					assert.seq = (a,b, text) => {
						if(!(a === b)){
							throw new Error(`assertion failed, '${a}' !== '${b}'` +( text ? text : ''))
						}
					};
					assert.mustThrow = (cb) => {
						try{
							cb()
						}catch(e){
							return e
						}
						throw new Error(`Code which should throw, didnt: \n${cb}`)
					}
					assert.mustThrowAsync = async (cb) => {
						try{
							await cb()
						}catch(e){
							return e
						}
						throw new Error(`Code which should throw, didnt: \n${cb}`)
					}
					").unwrap();

					$($t)*
				}).await.unwrap();
			}
		};
	}
	pub(crate) use create_test_context;

	#[tokio::test]
	async fn exists() {
		create_test_context!(ctx => {
			let globals = ctx.globals();
			globals.get::<_,Function>("fetch").unwrap();
			let response = globals.get::<_,Function>("Response").unwrap();
			assert!(response.is_constructor());
			let request = globals.get::<_,Function>("Request").unwrap();
			assert!(request .is_constructor());
			let blob = globals.get::<_,Function>("Blob").unwrap();
			assert!(blob.is_constructor());
			let form_data = globals.get::<_,Function>("FormData").unwrap();
			assert!(form_data.is_constructor());
			let headers = globals.get::<_,Function>("Headers").unwrap();
			assert!(headers.is_constructor());
		})
		.await
	}

	#[tokio::test]
	async fn test_tests() {
		create_test_context!(ctx => {
			assert!(ctx.eval::<(),_>("assert(false)").is_err());
			ctx.eval::<(),_>("assert(true)").unwrap();
			assert!(ctx.eval::<(),_>("assert.eq(1,2)").is_err());
			ctx.eval::<(),_>("assert.eq(1,1)").unwrap();
			ctx.eval::<(),_>("assert.eq(1,'1')").unwrap();
			ctx.eval::<(),_>("assert.seq(1,1)").unwrap();
			assert!(ctx.eval::<(),_>("assert.seq(1,2)").is_err());
			assert!(ctx.eval::<(),_>("assert.seq(1,'1')").is_err());
			assert!(ctx.eval::<(),_>("assert.mustThrow(() => {
				// don't throw
			})").is_err());
			assert!(ctx.eval::<(),_>("assert.mustThrow(() => {
				throw new Error('an error')
			})").is_ok());
		})
		.await;
	}
}
