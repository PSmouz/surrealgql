use std::cell::{Cell, RefCell};
use std::result::Result as StdResult;
use std::sync::Arc;

use bytes::{Bytes, BytesMut};
use futures::{Stream, StreamExt};
use js::{ArrayBuffer, Class, Ctx, Error, Exception, FromJs, Result, Type, TypedArray, Value};

use super::classes::Blob;
use crate::exec::memory::Reservation;
use crate::fnc::script::fetch::stream::ReadableStream;
use crate::fnc::script::fetch::{FetchGuard, RequestError, control_flow_message};

pub type StreamItem = StdResult<Bytes, RequestError>;

/// Buffered body bytes paired with their optional query-memory reservation.
#[derive(Clone)]
pub(crate) struct TrackedBytes {
	pub(crate) bytes: Bytes,
	pub(crate) reservation: Option<Arc<Reservation>>,
}

#[derive(Clone)]
pub enum BodyKind {
	Buffer,
	String,
	Blob(String),
}

pub(crate) enum BodyData {
	Buffer(TrackedBytes),
	Stream(RefCell<ReadableStream<StreamItem>>),
	// Returned when the body is already taken
	Used,
}

/// A struct representing the body mixin.
///
/// Implements [`FromJs`] for conversion from `Blob`, `ArrayBuffer`, any
/// `TypedBuffer` and `String`.
pub struct Body {
	/// The type of body
	pub kind: BodyKind,
	/// The data of the body
	pub(crate) data: Cell<BodyData>,
	/// Active limits, deadline, cancellation, and query memory accounting
	pub(crate) guard: FetchGuard,
}

impl Default for Body {
	fn default() -> Self {
		Body::new()
	}
}

impl Body {
	/// Create a new used body.
	pub fn new() -> Self {
		Body {
			kind: BodyKind::Buffer,
			data: Cell::new(BodyData::Used),
			guard: FetchGuard::default(),
		}
	}

	/// Returns whether the body is already used.
	pub fn used(&self) -> bool {
		match self.data.replace(BodyData::Used) {
			BodyData::Used => true,
			x @ (BodyData::Buffer(_) | BodyData::Stream(_)) => {
				self.data.set(x);
				false
			}
		}
	}

	/// Create a body from a buffer.
	pub fn buffer<B>(kind: BodyKind, buffer: B) -> Self
	where
		B: Into<Bytes>,
	{
		Self::tracked_buffer(
			kind,
			TrackedBytes {
				bytes: buffer.into(),
				reservation: None,
			},
		)
	}

	/// Reserves `len` bytes against the active `QueryMemory` in `ctx`, if any.
	pub(crate) fn reserve_in_ctx<'js>(
		ctx: &Ctx<'js>,
		len: usize,
	) -> Result<Option<Arc<Reservation>>> {
		if len == 0 {
			return Ok(None);
		}
		let Some(mem) = ctx
			.userdata::<crate::fnc::script::modules::surrealdb::query::QueryContext<'js>>()
			.and_then(|qctx| qctx.context.memory().cloned())
		else {
			return Ok(None);
		};
		let mut reservation = mem.pinned_reservation();
		let _ = reservation.charge(len);
		if let Err(cf) = reservation.insist_now() {
			return Err(Exception::throw_type(ctx, &control_flow_message(cf)));
		}
		Ok(Some(Arc::new(reservation)))
	}

	/// Create a body from a buffer, accounting against `QueryMemory` if active in `ctx`.
	pub fn buffer_in_ctx<'js, B>(ctx: &Ctx<'js>, kind: BodyKind, buffer: B) -> Result<Self>
	where
		B: Into<Bytes>,
	{
		let bytes: Bytes = buffer.into();
		let reservation = Self::reserve_in_ctx(ctx, bytes.len())?;
		Ok(Self::tracked_buffer(
			kind,
			TrackedBytes {
				bytes,
				reservation,
			},
		))
	}

	/// Create a body from a buffer paired with a query-memory reservation.
	pub(crate) fn tracked_buffer(kind: BodyKind, tracked: TrackedBytes) -> Self {
		Body {
			kind,
			data: Cell::new(BodyData::Buffer(tracked)),
			guard: FetchGuard::default(),
		}
	}

	/// Create a body from a stream with an explicit [`FetchGuard`].
	pub(crate) fn stream_with_guard<S>(kind: BodyKind, stream: S, guard: FetchGuard) -> Self
	where
		S: Stream<Item = StreamItem> + Send + Sync + 'static,
	{
		Body {
			kind,
			data: Cell::new(BodyData::Stream(RefCell::new(ReadableStream::new(stream)))),
			guard,
		}
	}

	/// Returns the data from the body as a buffer while enforcing the active
	/// byte limit, query/script deadline, cancellation, and query memory ceiling.
	///
	/// If the body is a stream this future only returns when the full body is
	/// consumed or a limit/timeout/cancellation aborts it.
	pub(crate) async fn to_buffer(&self) -> StdResult<Option<TrackedBytes>, RequestError> {
		match self.data.replace(BodyData::Used) {
			BodyData::Buffer(x) => Ok(Some(x)),
			BodyData::Stream(stream) => {
				let mut stream = stream.into_inner();
				let mut res = BytesMut::new();
				let mut total: u64 = 0;
				let mut reservation = match &self.guard.memory {
					Some(mem) => mem.pinned_reservation(),
					None => Reservation::unbounded(),
				};

				while let Some(item) = self.guard.run(stream.next()).await? {
					let chunk = item?;
					if chunk.is_empty() {
						continue;
					}
					let next_total = total.saturating_add(chunk.len() as u64);
					if next_total > self.guard.max_bytes {
						return Err(RequestError::ResponseTooLarge {
							actual: None,
							max_bytes: self.guard.max_bytes,
						});
					}
					let _ = reservation.charge(chunk.len());
					if let Err(cf) = reservation.insist_now() {
						return Err(RequestError::MemoryExceeded(control_flow_message(cf)));
					}
					res.extend_from_slice(&chunk);
					total = next_total;
				}

				let reservation = if self.guard.memory.is_some() && total > 0 {
					Some(Arc::new(reservation))
				} else {
					None
				};
				Ok(Some(TrackedBytes {
					bytes: res.freeze(),
					reservation,
				}))
			}
			BodyData::Used => Ok(None),
		}
	}

	/// Clones the body, teeing any underlying stream with bounded byte & memory accounting.
	pub fn clone_js(&self) -> Self {
		let data = match self.data.replace(BodyData::Used) {
			BodyData::Buffer(x) => {
				let res = BodyData::Buffer(x.clone());
				self.data.set(BodyData::Buffer(x));
				res
			}
			BodyData::Stream(stream) => {
				let tee = stream.borrow_mut().tee(self.guard.max_bytes, self.guard.memory.clone());
				self.data.set(BodyData::Stream(stream));
				BodyData::Stream(RefCell::new(tee))
			}
			BodyData::Used => BodyData::Used,
		};
		Self {
			kind: self.kind.clone(),
			data: Cell::new(data),
			guard: self.guard.clone(),
		}
	}
}

/// Copies the bytes of a typed array or array buffer out of the JS engine's
/// memory while charging `QueryMemory` beforehand, failing if detached.
macro_rules! copy_tracked_body {
	($ctx:expr, $array:expr) => {{
		// SAFETY: the slice aliases memory owned by the JS engine and is copied
		// before any JavaScript can run, so the backing store cannot be detached or
		// reallocated while it is borrowed.
		let slice = unsafe { $array.as_bytes() }
			.ok_or_else(|| Exception::throw_type($ctx, "Buffer is already detached"))?;
		let reservation = Body::reserve_in_ctx($ctx, slice.len())?;
		let bytes = Bytes::copy_from_slice(slice);
		Body::tracked_buffer(
			BodyKind::Buffer,
			TrackedBytes {
				bytes,
				reservation,
			},
		)
	}};
}

impl<'js> FromJs<'js> for Body {
	fn from_js(ctx: &Ctx<'js>, value: Value<'js>) -> Result<Self> {
		let object = match value.type_of() {
			Type::String => {
				let string = value.into_string().expect("type checked as string").to_string()?;
				return Body::buffer_in_ctx(ctx, BodyKind::String, string);
			}
			Type::Object => value.as_object().expect("type checked as object"),
			x @ (Type::Uninitialized
			| Type::Undefined
			| Type::Null
			| Type::Bool
			| Type::Int
			| Type::Float
			| Type::Symbol
			| Type::Array
			| Type::Constructor
			| Type::Function
			| Type::Promise
			| Type::Exception
			| Type::Proxy
			| Type::Module
			| Type::BigInt
			| Type::Unknown) => {
				return Err(Error::FromJs {
					from: x.as_str(),
					to: "Blob, TypedArray, FormData, URLSearchParams, or String",
					message: None,
				});
			}
		};
		if let Some(x) = Class::<Blob>::from_object(object) {
			let borrow = x.borrow();
			return Ok(Body::tracked_buffer(
				BodyKind::Blob(borrow.mime.clone()),
				TrackedBytes {
					bytes: borrow.data.clone(),
					reservation: borrow.reservation.clone(),
				},
			));
		}
		if let Ok(x) = TypedArray::<i8>::from_object(object.clone()) {
			return Ok(copy_tracked_body!(ctx, x));
		}
		if let Ok(x) = TypedArray::<u8>::from_object(object.clone()) {
			return Ok(copy_tracked_body!(ctx, x));
		}
		if let Ok(x) = TypedArray::<i16>::from_object(object.clone()) {
			return Ok(copy_tracked_body!(ctx, x));
		}
		if let Ok(x) = TypedArray::<u16>::from_object(object.clone()) {
			return Ok(copy_tracked_body!(ctx, x));
		}
		if let Ok(x) = TypedArray::<i32>::from_object(object.clone()) {
			return Ok(copy_tracked_body!(ctx, x));
		}
		if let Ok(x) = TypedArray::<u32>::from_object(object.clone()) {
			return Ok(copy_tracked_body!(ctx, x));
		}
		if let Ok(x) = TypedArray::<i64>::from_object(object.clone()) {
			return Ok(copy_tracked_body!(ctx, x));
		}
		if let Ok(x) = TypedArray::<u64>::from_object(object.clone()) {
			return Ok(copy_tracked_body!(ctx, x));
		}
		if let Some(x) = ArrayBuffer::from_object(object.clone()) {
			return Ok(copy_tracked_body!(ctx, x));
		}

		Err(Error::FromJs {
			from: "object",
			to: "Blob, TypedArray, FormData, URLSearchParams, or String",
			message: None,
		})
	}
}
