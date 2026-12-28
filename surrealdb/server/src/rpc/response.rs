use std::sync::Arc;

use axum::extract::ws::Message;
use surrealdb_core::rpc::format::Format;
use surrealdb_rpc::{
	DbResponse, DbResult, EncodedPayload, EncodedRows, OutgoingFrame, QueryStreamFrame, Trace,
};
use surrealdb_types::{Error as TypesError, Geometry, RecordIdKey, Value};
use tokio::sync::mpsc::Sender;
use tokio::sync::mpsc::error::TrySendError;
use tracing::Span;

use crate::rpc::format::WsFormat;
use crate::rpc::websocket::Websocket;

/// Serialise a response for the WebSocket wire, returning its payload byte
/// length alongside the encoded [`Message`].
///
/// A response that cannot be encoded is replaced by an encoding of that
/// failure, carrying the same request and session ids, so a caller always has
/// a message to deliver.
///
/// Per-RPC duration, outcome, and method labels are recorded centrally in
/// [`surrealdb_core::rpc::protocol`] via [`RpcEvent`], so this only handles
/// serialisation -- it emits no telemetry of its own. Network byte counters
/// for the outbound frame are recorded by the WebSocket write loop in
/// [`crate::rpc::websocket`].
pub(crate) fn encode_with_len(response: DbResponse, fmt: Format) -> (usize, Message) {
	// Get the request id
	let id = response.id.clone();
	let session_id = response.session_id;
	// Create a new tracing span
	let span = Span::current();
	// Log the rpc response call
	debug!("Process RPC response");
	// Record tracing details for errors
	if let Err(err) = &response.result {
		span.record("otel.status_code", "ERROR");
		span.record("rpc.error_kind", format!("{:?}", err.kind_str()));
		span.record("rpc.error_message", err.message());
	}
	// Process the response for the format
	match fmt.res_ws(response) {
		Ok(res) => res,
		Err(err) => fmt
			.res_ws(DbResponse::failure(id, session_id, err))
			.expect("Serialising internal error should always succeed"),
	}
}

fn encode(response: DbResponse, fmt: Format) -> Message {
	encode_with_len(response, fmt).1
}

/// Bytes charged for every value node, envelope field and error link: enough
/// for any fixed-size scalar (number, datetime, duration, uuid) in any wire
/// format, including its JSON punctuation or its Flatbuffers table and offset.
const NODE_BYTES: usize = 64;

/// Bytes charged per byte of binary data, which no format writes as more than
/// four bytes per byte.
const DATA_FACTOR: usize = 4;

/// An upper bound on the bytes `text` takes as a string in any wire format:
/// JSON escapes a control character as six bytes, a quote or backslash as
/// two, and a non-ASCII character as at most three per UTF-8 byte; every other
/// format writes the UTF-8 bytes as they are.
fn text_len(text: &str) -> usize {
	text.bytes()
		.map(|b| match b {
			0x00..=0x1f => 6,
			b'"' | b'\\' => 2,
			0x80..=0xff => 3,
			_ => 1,
		})
		.sum()
}

/// An upper bound on encoded bytes, accumulated over a value tree and capped
/// at the connection's whole outbound budget.
///
/// Once the running total reaches the cap the walk stops: the charge is clamped
/// to the budget anyway, so nothing past that point can change it. Anything the
/// bound does not model (traces, rows encoded in a format other than the
/// connection's) is charged the cap outright.
struct WireBound {
	total: usize,
	cap: usize,
}

impl WireBound {
	/// Add `bytes`, returning whether the walk should continue.
	fn add(&mut self, bytes: usize) -> bool {
		self.total = self.total.saturating_add(bytes);
		self.total < self.cap
	}

	fn data(&mut self, len: usize) -> bool {
		self.add(NODE_BYTES.saturating_add(len.saturating_mul(DATA_FACTOR)))
	}

	fn text(&mut self, text: &str) -> bool {
		self.add(NODE_BYTES.saturating_add(text_len(text)))
	}

	fn saturate(&mut self) -> bool {
		self.total = self.total.max(self.cap);
		false
	}

	fn value(&mut self, val: &Value) -> bool {
		match val {
			Value::String(s) => self.text(s),
			Value::Bytes(b) => self.data(b.len()),
			Value::Table(t) => self.text(t),
			Value::Regex(r) => self.text(r.as_str()),
			Value::File(f) => self.text(&f.bucket) && self.text(&f.key),
			Value::Array(arr) => self.add(NODE_BYTES) && arr.iter().all(|v| self.value(v)),
			Value::Set(set) => self.add(NODE_BYTES) && set.iter().all(|v| self.value(v)),
			Value::Object(obj) => {
				self.add(NODE_BYTES) && obj.iter().all(|(k, v)| self.text(k) && self.value(v))
			}
			Value::Range(range) => {
				self.add(NODE_BYTES) && self.bound(range.start()) && self.bound(range.end())
			}
			Value::RecordId(id) => self.text(&id.table) && self.key(&id.key),
			Value::Geometry(geo) => self.geometry(geo),
			Value::None
			| Value::Null
			| Value::Bool(_)
			| Value::Number(_)
			| Value::Duration(_)
			| Value::Datetime(_)
			| Value::Date(_)
			| Value::Time(_)
			| Value::Timestamp(_)
			| Value::Interval(_)
			| Value::Uuid(_) => self.add(NODE_BYTES),
		}
	}

	fn bound(&mut self, bound: std::ops::Bound<&Value>) -> bool {
		match bound {
			std::ops::Bound::Included(v) | std::ops::Bound::Excluded(v) => self.value(v),
			std::ops::Bound::Unbounded => self.add(NODE_BYTES),
		}
	}

	fn key(&mut self, key: &RecordIdKey) -> bool {
		match key {
			RecordIdKey::Number(_) | RecordIdKey::Uuid(_) => self.add(NODE_BYTES),
			RecordIdKey::String(s) => self.text(s),
			RecordIdKey::Array(arr) => self.add(NODE_BYTES) && arr.iter().all(|v| self.value(v)),
			RecordIdKey::Object(obj) => {
				self.add(NODE_BYTES) && obj.iter().all(|(k, v)| self.text(k) && self.value(v))
			}
			RecordIdKey::Range(range) => {
				self.add(NODE_BYTES) && self.key_bound(range.start()) && self.key_bound(range.end())
			}
		}
	}

	fn key_bound(&mut self, bound: std::ops::Bound<&RecordIdKey>) -> bool {
		match bound {
			std::ops::Bound::Included(k) | std::ops::Bound::Excluded(k) => self.key(k),
			std::ops::Bound::Unbounded => self.add(NODE_BYTES),
		}
	}

	/// Each coordinate pair and each ring, line or member is a node.
	fn geometry(&mut self, geo: &Geometry) -> bool {
		let nodes = |coords: usize| NODE_BYTES.saturating_mul(coords.saturating_add(1));
		match geo {
			Geometry::Point(_) => self.add(nodes(1)),
			Geometry::Line(line) => self.add(nodes(line.0.len())),
			Geometry::Polygon(poly) => {
				self.add(nodes(poly.exterior().0.len()))
					&& poly.interiors().iter().all(|ring| self.add(nodes(ring.0.len())))
			}
			Geometry::MultiPoint(points) => self.add(nodes(points.0.len())),
			Geometry::MultiLine(lines) => {
				self.add(NODE_BYTES) && lines.0.iter().all(|line| self.add(nodes(line.0.len())))
			}
			Geometry::MultiPolygon(polys) => {
				self.add(NODE_BYTES)
					&& polys.0.iter().all(|poly| {
						self.add(nodes(poly.exterior().0.len()))
							&& poly.interiors().iter().all(|ring| self.add(nodes(ring.0.len())))
					})
			}
			Geometry::Collection(geos) => {
				self.add(NODE_BYTES) && geos.iter().all(|g| self.geometry(g))
			}
		}
	}

	/// An error and its cause chain: each link's message, plus a node for its
	/// code, kind and details.
	fn error(&mut self, err: &TypesError) -> bool {
		let mut link = Some(err);
		while let Some(err) = link {
			if !(self.text(err.message()) && self.add(NODE_BYTES.saturating_mul(3))) {
				return false;
			}
			link = err.cause();
		}
		true
	}

	/// Rows already encoded in the connection's format are copied as they are;
	/// rows in any other format are transcoded, and charged the cap.
	fn rows(&mut self, rows: &EncodedRows, fmt: Format) -> bool {
		if fmt.row_format() != Some(rows.format()) {
			return self.saturate();
		}
		self.add(rows.bytes().len().saturating_add(rows.len().saturating_mul(NODE_BYTES)))
	}

	fn trace(&mut self, trace: Option<&Trace>) -> bool {
		trace.is_none() || self.saturate()
	}
}

/// An upper bound on the encoded size of `response` in `fmt`, capped at `cap`.
///
/// The outbound budget is reserved for this many bytes before the response is
/// encoded, so encoding never materialises a frame the budget has not already
/// paid for; the reservation is trimmed to the exact length afterwards.
pub(crate) fn response_bound(response: &DbResponse, fmt: Format, cap: usize) -> usize {
	let mut wb = WireBound {
		total: 0,
		cap,
	};
	let _ = wb.add(NODE_BYTES.saturating_mul(8))
		&& response.id.as_ref().is_none_or(|id| wb.value(id))
		&& match &response.result {
			Ok(DbResult::Encoded(results)) => results.iter().all(|r| {
				wb.add(NODE_BYTES.saturating_mul(4))
					&& match &r.result {
						Ok(EncodedPayload::Rows(rows)) => wb.rows(rows, fmt),
						Ok(EncodedPayload::Value(val)) => wb.value(val),
						Err(err) => wb.error(err),
					}
			}),
			Ok(DbResult::Query(results)) => results.iter().all(|r| {
				wb.add(NODE_BYTES.saturating_mul(4))
					&& match &r.result {
						Ok(val) => wb.value(val),
						Err(err) => wb.error(err),
					}
			}),
			Ok(DbResult::Other(val)) => wb.value(val),
			Ok(DbResult::Live(n)) => {
				wb.add(NODE_BYTES.saturating_mul(3)) && wb.value(&n.record) && wb.value(&n.result)
			}
			Err(err) => wb.error(err),
		};
	wb.total.min(cap)
}

/// An upper bound on the encoded size of one `query_stream` frame in `fmt`,
/// capped at `cap`. See [`response_bound`].
pub(crate) fn frame_bound(frame: &OutgoingFrame, fmt: Format, cap: usize) -> usize {
	let mut wb = WireBound {
		total: 0,
		cap,
	};
	let _ = wb.add(NODE_BYTES.saturating_mul(8))
		&& match frame {
			OutgoingFrame::Rows {
				rows,
				trace,
				..
			} => wb.trace(trace.as_deref()) && wb.rows(rows, fmt),
			OutgoingFrame::Frame(QueryStreamFrame::Rows {
				values,
				trace,
				..
			}) => wb.trace(trace.as_deref()) && values.iter().all(|v| wb.value(v)),
			OutgoingFrame::Frame(QueryStreamFrame::Value {
				value,
				trace,
				..
			}) => wb.trace(trace.as_deref()) && wb.value(value),
			OutgoingFrame::Frame(QueryStreamFrame::Finished {
				error,
				trace,
				..
			}) => wb.trace(trace.as_deref()) && error.as_ref().is_none_or(|e| wb.error(e)),
			OutgoingFrame::Frame(QueryStreamFrame::End {
				error,
				..
			}) => error.as_ref().is_none_or(|e| wb.error(e)),
			OutgoingFrame::Frame(QueryStreamFrame::Begin {
				..
			}) => true,
		};
	wb.total.min(cap)
}

/// Outbound budget and a reply-channel slot reserved for one frame before it is
/// encoded.
pub(crate) struct OutboundSlot {
	/// `None` when the frame goes to a channel other than the connection's reply
	/// channel, whose frames the byte budget does not meter.
	bytes: Option<tokio::sync::OwnedSemaphorePermit>,
	slot: tokio::sync::mpsc::OwnedPermit<Message>,
}

/// Reserve `bound` bytes of `rpc`'s outbound budget, then a slot on `chn`,
/// without waiting. See [`reserve_outbound`].
pub(crate) fn try_reserve_outbound(
	rpc: &Websocket,
	chn: &Sender<Message>,
	bound: usize,
) -> Result<OutboundSlot, TrySendError<()>> {
	let bytes = if chn.same_channel(&rpc.channel) {
		let charge = rpc.flow_control.outbound_charge(bound);
		Some(rpc.flow_control.try_acquire_outbound_bytes(charge).ok_or(TrySendError::Full(()))?)
	} else {
		None
	};
	let slot = chn.clone().try_reserve_owned().map_err(|err| match err {
		TrySendError::Full(_) => TrySendError::Full(()),
		TrySendError::Closed(_) => TrySendError::Closed(()),
	})?;
	Ok(OutboundSlot {
		bytes,
		slot,
	})
}

/// Reserve `bound` bytes of `rpc`'s outbound budget, then a slot on `chn`.
///
/// The caller holds no encoded frame while this waits and encodes only once it
/// returns, so the bytes encoded for queued or queueing frames never exceed
/// the budget by more than the one frame a charge larger than the whole budget
/// is clamped down from. `None` when the channel has closed. Callers race this
/// against their own cancellation and timeouts.
pub(crate) async fn reserve_outbound(
	rpc: &Websocket,
	chn: &Sender<Message>,
	bound: usize,
) -> Option<OutboundSlot> {
	let bytes = if chn.same_channel(&rpc.channel) {
		let charge = rpc.flow_control.outbound_charge(bound);
		Some(Arc::clone(&rpc.flow_control.outbound_bytes).acquire_many_owned(charge).await.ok()?)
	} else {
		None
	};
	let slot = chn.clone().reserve_owned().await.ok()?;
	Some(OutboundSlot {
		bytes,
		slot,
	})
}

/// Queue a frame of `len` encoded bytes in its reserved slot, trimming the
/// reservation to the frame's exact charge.
///
/// A frame larger than its bound (which the bound is built never to allow)
/// takes whatever extra budget is free and is queued regardless: it is never
/// held while waiting for more.
pub(crate) fn queue_outbound(rpc: &Websocket, reserved: OutboundSlot, len: usize, msg: Message) {
	let OutboundSlot {
		bytes,
		slot,
	} = reserved;
	let Some(mut bytes) = bytes else {
		slot.send(msg);
		return;
	};
	let flow = &rpc.flow_control;
	let charge = flow.outbound_charge(len) as usize;
	let held = bytes.num_permits();
	if charge < held {
		if let Some(exact) = bytes.split(charge) {
			bytes = exact;
		}
	} else if charge > held
		&& let Some(extra) = flow.try_acquire_outbound_bytes((charge - held) as u32)
	{
		bytes.merge(extra);
	}
	// Recording the permit and sending under one lock keeps the permit queue
	// in the reply channel's FIFO order.
	let _order =
		flow.outbound_encode_lock.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
	flow.record_queued_permit(len, bytes);
	slot.send(msg);
}

/// Send the response to the WebSocket channel, reserving capacity before
/// encoding.
///
/// Reserving a channel slot before calling [`encode`] prevents blocked handlers
/// from materialising serialized frames outside the channel while waiting for a
/// slow reader. Anything the server produces unprompted must use [`try_send`]
/// instead.
pub async fn send(response: DbResponse, fmt: Format, chn: Sender<Message>) {
	let Ok(permit) = chn.reserve().await else {
		return;
	};
	permit.send(encode(response, fmt));
}

/// Send the response to the WebSocket channel under `rpc`'s outbound byte
/// budget and cancellation scope.
///
/// Budget and channel slot are reserved for the response's [`response_bound`]
/// before it is encoded, and trimmed to its exact length once it is; see
/// [`reserve_outbound`] for the bound this keeps.
pub(crate) async fn send_bounded(rpc: &Websocket, response: DbResponse, chn: Sender<Message>) {
	let bound = response_bound(&response, rpc.format, rpc.flow_control.max_queued_bytes);
	let reserved = match try_reserve_outbound(rpc, &chn, bound) {
		Ok(reserved) => reserved,
		Err(TrySendError::Closed(())) => return,
		Err(TrySendError::Full(())) => {
			let wait = reserve_outbound(rpc, &chn, bound);
			let Some(Some(reserved)) = Box::pin(rpc.flow_control.wait_for_send(rpc, wait)).await
			else {
				return;
			};
			reserved
		}
	};
	let (len, msg) = rpc.flow_control.encode_response(response, rpc.format);
	queue_outbound(rpc, reserved, len, msg);
}

/// Queue the response on the WebSocket channel without waiting for capacity.
///
/// `Err(Full)` means the client has stopped reading -- the write loop drains
/// the queue as fast as the socket accepts it, so nothing the caller can do
/// would make room -- and `Err(Closed)` that the connection has already gone
/// away. The two call for different answers, so they are handed back
/// unmerged.
pub fn try_send(
	response: DbResponse,
	fmt: Format,
	chn: &Sender<Message>,
) -> Result<(), TrySendError<Message>> {
	chn.try_send(encode(response, fmt))
}

#[cfg(test)]
mod tests {
	use std::collections::BTreeMap;
	use std::ops::Bound;

	use surrealdb_rpc::{DbResponse, DbResult, QueryResult, QueryType};
	use surrealdb_types::{
		Array, Bytes, Datetime, Duration, File, Number, Object, Range, RecordId, RecordIdKey, Set,
		Table, Uuid, Value,
	};

	use super::*;

	/// Values covering every variant the bound walks, with text that JSON
	/// escapes at its worst ratio.
	fn values() -> Vec<Value> {
		let escaped = "\u{1}".repeat(64);
		let scalars = vec![
			Value::None,
			Value::Null,
			Value::Bool(false),
			Value::Number(Number::Int(i64::MIN)),
			Value::Number(Number::Float(-1.234_567_890_123_456_7e-300)),
			Value::Duration(Duration::from_secs(u64::MAX / 4)),
			Value::Datetime(Datetime::now()),
			Value::Uuid(Uuid::new_v4()),
			Value::String(escaped.clone()),
			Value::String("\"\\é€𝄞".repeat(16)),
			Value::Bytes(Bytes::from(vec![0xff_u8; 64])),
			Value::Table(Table::new(escaped.clone())),
			Value::File(File::new(escaped.clone(), format!("/{escaped}"))),
			Value::Regex("a.*b".parse().expect("a valid regex")),
		];
		let array = Value::Array(Array::from(scalars.clone()));
		let object = Value::Object(Object::from(BTreeMap::from([
			(escaped.clone(), array.clone()),
			("k".to_string(), Value::Set(Set::from(scalars.clone()))),
		])));
		let set = Value::Set(Set::from(vec![array.clone(), object.clone()]));
		let range = Value::Range(Box::new(Range::new(
			Bound::Included(object.clone()),
			Bound::Excluded(array.clone()),
		)));
		let record = Value::RecordId(RecordId::new(
			escaped.as_str(),
			RecordIdKey::Array(Array::from(scalars.clone())),
		));
		let mut all = scalars;
		all.extend([array, object, set, range, record]);
		all
	}

	fn formats() -> [Format; 5] {
		[Format::Json, Format::Cbor, Format::Cbor2, Format::Flatbuffers, Format::Shaped]
	}

	#[test]
	fn response_bound_covers_the_encoded_response_in_every_format() {
		let cap = usize::MAX;
		let responses = |value: &Value| {
			[
				DbResponse::success(
					Some(Value::String("id".into())),
					None,
					DbResult::Other(value.clone()),
				),
				DbResponse::success(
					None,
					None,
					DbResult::Query(vec![QueryResult {
						time: std::time::Duration::from_millis(1),
						result: Ok(value.clone()),
						query_type: QueryType::Other,
					}]),
				),
			]
		};
		for value in values() {
			for fmt in formats() {
				for (bounded, encoded) in responses(&value).into_iter().zip(responses(&value)) {
					let bound = response_bound(&bounded, fmt, cap);
					let Ok((len, _)) = fmt.res_ws(encoded) else {
						continue;
					};
					assert!(len <= bound, "{fmt:?}: encoded {len} > bound {bound} for {value:?}");
				}
			}
		}
	}

	#[test]
	fn response_bound_is_capped() {
		let value = Value::Array(Array::from(values()));
		let response = DbResponse::success(None, None, DbResult::Other(value));
		assert_eq!(response_bound(&response, Format::Json, 100), 100);
		assert!(response_bound(&response, Format::Json, usize::MAX) > 100);
	}
}
