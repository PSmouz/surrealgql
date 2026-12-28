//! The RPC WebSocket: the upgrade of `/rpc` and the socket it yields.
//!
//! [`RpcUpgrade`] is axum's [`WebSocketUpgrade`] with the connection kept back: axum validates
//! the handshake, chooses the subprotocol and writes the `101` response exactly as it does for
//! any other route, and the upgraded connection is driven by a [`RpcSocket`] rather than by
//! axum's own socket.
//!
//! [`RpcSocket`] reads and writes axum [`Message`]s, as axum's socket does. A data message no
//! longer than [`DIRECT`] is written by tungstenite, which copies it into its write buffer and
//! coalesces it with the messages around it. A longer one is written past that buffer, as frames
//! of at most [`FRAME`] bytes (RFC 6455 §5.4) whose payloads are slices of the message: its bytes
//! are neither copied nor, when the connection takes only part of a write, moved.
//!
//! Both writers share one connection through [`DirectIo`], which is the only path to it: the
//! frames written past tungstenite are queued there, and a write of tungstenite's is taken only
//! once that queue is empty. So no byte of tungstenite's, a pong it sends while reading included,
//! lands inside such a frame. A message is queued only once tungstenite's buffer is flushed, so
//! messages leave in the order they were sent.

use std::collections::VecDeque;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll, ready};

use axum::extract::FromRequestParts;
use axum::extract::ws::{Message, WebSocketUpgrade};
use axum::response::Response;
use bytes::{Buf, Bytes};
use futures::{Sink, Stream};
use http::HeaderValue;
use http::request::Parts;
use hyper::upgrade::{OnUpgrade, Upgraded};
use hyper_util::rt::TokioIo;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::error::ProtocolError;
use tokio_tungstenite::tungstenite::protocol::frame::coding::{CloseCode, Data, OpCode};
use tokio_tungstenite::tungstenite::protocol::frame::{FrameHeader, Utf8Bytes};
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, Role, WebSocketConfig};
use tokio_tungstenite::tungstenite::{Error as WsError, Message as WsMessage};

/// The longest data message tungstenite writes: a longer one is written past its buffer.
pub(crate) const DIRECT: usize = 64 * 1024;

/// The largest frame a data message is written in: a longer message is fragmented. It is
/// tungstenite's default `max_frame_size`, so that a client with that default reads every frame.
pub(crate) const FRAME: usize = 16 * 1024 * 1024;

/// The limits and buffers of every WebSocket the server accepts, on `/rpc`, `/sql` and
/// `/graphql` alike.
pub(crate) fn config() -> WebSocketConfig {
	WebSocketConfig::default()
		// The largest frame accepted, to prevent oversized frames
		.max_frame_size(Some(*crate::cnf::WEBSOCKET_MAX_MESSAGE_SIZE))
		// The largest message accepted, to prevent memory exhaustion
		.max_message_size(Some(*crate::cnf::WEBSOCKET_MAX_MESSAGE_SIZE))
		// The read buffer for incoming data
		.read_buffer_size(*crate::cnf::WEBSOCKET_READ_BUFFER_SIZE)
		// The write buffer for outgoing data
		.write_buffer_size(*crate::cnf::WEBSOCKET_WRITE_BUFFER_SIZE)
		// The write buffer past which backpressure applies
		.max_write_buffer_size(*crate::cnf::WEBSOCKET_MAX_WRITE_BUFFER_SIZE)
}

/// A WebSocket upgrade of `/rpc`, `/sql` or `/graphql`: axum's extractor, with the upgraded
/// connection kept for a [`RpcSocket`].
pub(crate) struct RpcUpgrade {
	axum: WebSocketUpgrade,
	connection: OnUpgrade,
}

impl<S: Send + Sync> FromRequestParts<S> for RpcUpgrade {
	type Rejection = <WebSocketUpgrade as FromRequestParts<S>>::Rejection;

	async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
		// axum is given an upgrade that never completes in place of the connection's, so the
		// handshake is judged, and refused, exactly as axum judges it.
		let connection = parts.extensions.remove::<OnUpgrade>();
		if connection.is_some() {
			parts.extensions.insert(hyper::upgrade::on(http::Request::new(())));
		}
		let axum = WebSocketUpgrade::from_request_parts(parts, state).await?;
		// axum refuses a request with no upgrade to take, so one was taken here.
		let connection = connection.expect("axum accepted an upgrade the request does not carry");
		Ok(Self {
			axum,
			connection,
		})
	}
}

impl RpcUpgrade {
	/// Offer `protocols`, in order of preference, as [`WebSocketUpgrade::protocols`] does.
	pub(crate) fn protocols<I>(mut self, protocols: I) -> Self
	where
		I: IntoIterator,
		I::Item: Into<std::borrow::Cow<'static, str>>,
	{
		self.axum = self.axum.protocols(protocols);
		self
	}

	/// The `101` response, after which the connection is run as a [`RpcSocket`] with `config`
	/// by `callback`; `on_failed` is told when the connection cannot be upgraded.
	pub(crate) fn on_upgrade<C, Fut>(
		self,
		config: WebSocketConfig,
		on_failed: impl FnOnce(hyper::Error) + Send + 'static,
		callback: C,
	) -> Response
	where
		C: FnOnce(RpcSocket) -> Fut + Send + 'static,
		Fut: Future<Output = ()> + Send + 'static,
	{
		let protocol = self.axum.selected_protocol().cloned();
		let connection = self.connection;
		tokio::spawn(async move {
			let upgraded = match connection.await {
				Ok(upgraded) => upgraded,
				Err(err) => return on_failed(err),
			};
			let stream = WebSocketStream::from_raw_socket(
				DirectIo::new(TokioIo::new(upgraded)),
				Role::Server,
				Some(config),
			)
			.await;
			callback(RpcSocket::new(stream, protocol)).await;
		});
		// axum's own upgrade is of the stand-in, which fails at once and is ignored.
		self.axum.on_failed_upgrade(|_| {}).on_upgrade(|_| async {})
	}
}

/// A connection carrying a WebSocket, with the frames written past tungstenite queued in front of
/// what tungstenite writes.
///
/// A write, flush or shutdown first writes the queued frames; until they are all written it takes
/// nothing else and is pending. Tungstenite reads a pending write as one it may retry, so a reply
/// it owes while reading is held, not lost, and reading goes on.
pub(crate) struct DirectIo<S> {
	io: S,
	/// Frame headers and payloads not yet written, in order.
	queued: VecDeque<Bytes>,
	/// Bytes tungstenite has written through, since [`RpcSocket`] last saw its buffer flushed.
	passed: usize,
}

impl<S> DirectIo<S> {
	pub(crate) fn new(io: S) -> Self {
		Self {
			io,
			queued: VecDeque::new(),
			passed: 0,
		}
	}
}

impl<S: AsyncWrite + Unpin> DirectIo<S> {
	/// Write the queued frames, as far as the connection takes them.
	fn poll_queued(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
		while !self.queued.is_empty() {
			let written = if self.io.is_write_vectored() {
				let mut slices = [io::IoSlice::new(&[]); 16];
				let count = self.queued.len().min(slices.len());
				for (slice, chunk) in slices.iter_mut().zip(&self.queued) {
					*slice = io::IoSlice::new(chunk);
				}
				ready!(Pin::new(&mut self.io).poll_write_vectored(cx, &slices[..count]))?
			} else {
				ready!(Pin::new(&mut self.io).poll_write(cx, &self.queued[0]))?
			};
			if written == 0 {
				return Poll::Ready(Err(io::ErrorKind::WriteZero.into()));
			}
			self.consume(written);
		}
		Poll::Ready(Ok(()))
	}

	/// Drop the first `written` bytes of the queue.
	fn consume(&mut self, mut written: usize) {
		while written > 0 {
			let chunk = self.queued.front_mut().expect("a write takes no more than was queued");
			if written < chunk.len() {
				chunk.advance(written);
				return;
			}
			written -= chunk.len();
			self.queued.pop_front();
		}
	}
}

impl<S: AsyncRead + Unpin> AsyncRead for DirectIo<S> {
	fn poll_read(
		mut self: Pin<&mut Self>,
		cx: &mut Context<'_>,
		buf: &mut ReadBuf<'_>,
	) -> Poll<io::Result<()>> {
		Pin::new(&mut self.io).poll_read(cx, buf)
	}
}

impl<S: AsyncWrite + Unpin> AsyncWrite for DirectIo<S> {
	fn poll_write(
		mut self: Pin<&mut Self>,
		cx: &mut Context<'_>,
		buf: &[u8],
	) -> Poll<io::Result<usize>> {
		ready!(self.poll_queued(cx))?;
		let written = ready!(Pin::new(&mut self.io).poll_write(cx, buf))?;
		self.passed += written;
		Poll::Ready(Ok(written))
	}

	fn poll_write_vectored(
		mut self: Pin<&mut Self>,
		cx: &mut Context<'_>,
		bufs: &[io::IoSlice<'_>],
	) -> Poll<io::Result<usize>> {
		ready!(self.poll_queued(cx))?;
		let written = ready!(Pin::new(&mut self.io).poll_write_vectored(cx, bufs))?;
		self.passed += written;
		Poll::Ready(Ok(written))
	}

	fn is_write_vectored(&self) -> bool {
		self.io.is_write_vectored()
	}

	fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
		ready!(self.poll_queued(cx))?;
		Pin::new(&mut self.io).poll_flush(cx)
	}

	fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
		ready!(self.poll_queued(cx))?;
		Pin::new(&mut self.io).poll_shutdown(cx)
	}
}

/// An upgraded `/rpc` connection, reading and writing axum [`Message`]s.
pub(crate) struct RpcSocket<S = TokioIo<Upgraded>> {
	inner: WebSocketStream<DirectIo<S>>,
	protocol: Option<HeaderValue>,
	/// The frames of a data message longer than [`DIRECT`], held until what tungstenite has
	/// buffered is written ahead of them.
	held: Vec<Bytes>,
	/// A close was sent or received, or reading ended: no data frame may follow.
	closed: bool,
	/// Bytes of the frames handed to tungstenite, and of the pongs it owes for the pings it read,
	/// since its buffer was last seen flushed.
	handed: usize,
}

impl<S: AsyncRead + AsyncWrite + Unpin> RpcSocket<S> {
	fn new(inner: WebSocketStream<DirectIo<S>>, protocol: Option<HeaderValue>) -> Self {
		Self {
			inner,
			protocol,
			held: Vec::new(),
			closed: false,
			handed: 0,
		}
	}

	/// The subprotocol the upgrade chose.
	pub(crate) fn protocol(&self) -> Option<&HeaderValue> {
		self.protocol.as_ref()
	}

	/// The bytes tungstenite holds unwritten: what was handed to it, or owed by it as the pong to
	/// a ping it read, less what it wrote through. A ping read before the pong to the one ahead of
	/// it was buffered replaces that pong, so this can count a pong more than tungstenite holds.
	fn unwritten(&self) -> usize {
		self.handed.saturating_sub(self.inner.get_ref().passed)
	}

	/// Flush tungstenite, after which it holds nothing unwritten.
	fn poll_flush_inner(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), WsError>> {
		ready!(Pin::new(&mut self.inner).poll_flush(cx))?;
		self.handed = 0;
		self.inner.get_mut().passed = 0;
		Poll::Ready(Ok(()))
	}

	/// Write the held frames, after everything tungstenite has buffered.
	fn poll_held(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), WsError>> {
		if !self.held.is_empty() {
			if self.closed {
				self.held.clear();
				return Poll::Ready(Err(WsError::Protocol(ProtocolError::SendAfterClosing)));
			}
			ready!(self.poll_flush_inner(cx))?;
			let held = std::mem::take(&mut self.held);
			self.inner.get_mut().queued.extend(held);
		}
		ready!(self.inner.get_mut().poll_queued(cx))?;
		Poll::Ready(Ok(()))
	}
}

/// The frames of a data message: a header and a slice of `data` for each [`FRAME`] bytes of it.
fn frames(data: &Bytes, opcode: Data) -> Vec<Bytes> {
	let mut frames = Vec::with_capacity(2 * data.len().div_ceil(FRAME));
	let mut at = 0;
	while at < data.len() {
		let end = (at + FRAME).min(data.len());
		let header = FrameHeader {
			is_final: end == data.len(),
			opcode: match at {
				0 => OpCode::Data(opcode),
				_ => OpCode::Data(Data::Continue),
			},
			..FrameHeader::default()
		};
		let length = (end - at) as u64;
		let mut encoded = Vec::with_capacity(header.len(length));
		header.format(length, &mut encoded).expect("a header is written to memory");
		frames.push(Bytes::from(encoded));
		frames.push(data.slice(at..end));
		at = end;
	}
	frames
}

/// What a message is written as: a message tungstenite writes, or the frames of a data message
/// longer than [`DIRECT`].
enum Outgoing {
	Message(WsMessage),
	Frames(Vec<Bytes>, Bytes, Data),
}

fn outgoing(message: Message) -> Result<Outgoing, WsError> {
	let (data, opcode) = match message {
		Message::Binary(data) => (data, Data::Binary),
		Message::Text(text) => (Bytes::from(text), Data::Text),
		Message::Ping(data) => return Ok(Outgoing::Message(WsMessage::Ping(data))),
		Message::Pong(data) => return Ok(Outgoing::Message(WsMessage::Pong(data))),
		Message::Close(close) => {
			let close = match close {
				Some(close) => Some(CloseFrame {
					code: CloseCode::from(close.code),
					reason: utf8(Bytes::from(close.reason))?,
				}),
				None => None,
			};
			return Ok(Outgoing::Message(WsMessage::Close(close)));
		}
	};
	if data.len() > DIRECT {
		return Ok(Outgoing::Frames(frames(&data, opcode), data, opcode));
	}
	Ok(Outgoing::Message(match opcode {
		Data::Text => WsMessage::Text(utf8(data)?),
		Data::Binary | Data::Continue | Data::Reserved(_) => WsMessage::Binary(data),
	}))
}

/// The bytes tungstenite writes for `message`: one unmasked frame, its header and payload.
fn framed_length(message: &WsMessage) -> usize {
	let payload = match message {
		// A close's payload is its two-byte code, then its reason.
		WsMessage::Close(Some(close)) => 2 + close.reason.len(),
		WsMessage::Text(_)
		| WsMessage::Binary(_)
		| WsMessage::Ping(_)
		| WsMessage::Pong(_)
		| WsMessage::Close(None)
		| WsMessage::Frame(_) => message.len(),
	};
	FrameHeader::default().len(payload as u64) + payload
}

/// Text that axum has already checked, as tungstenite's.
fn utf8(bytes: Bytes) -> Result<Utf8Bytes, WsError> {
	Utf8Bytes::try_from(bytes).map_err(|_| WsError::Utf8(String::from("invalid UTF-8")))
}

/// `message` as axum reads it; `None` for a raw frame, which a read never yields.
fn incoming(message: WsMessage) -> Option<Message> {
	Some(match message {
		WsMessage::Text(text) => Message::Text(
			axum::extract::ws::Utf8Bytes::try_from(Bytes::from(text))
				.expect("tungstenite yields only valid UTF-8"),
		),
		WsMessage::Binary(data) => Message::Binary(data),
		WsMessage::Ping(data) => Message::Ping(data),
		WsMessage::Pong(data) => Message::Pong(data),
		WsMessage::Close(Some(close)) => Message::Close(Some(axum::extract::ws::CloseFrame {
			code: close.code.into(),
			reason: axum::extract::ws::Utf8Bytes::try_from(Bytes::from(close.reason))
				.expect("tungstenite yields only valid UTF-8"),
		})),
		WsMessage::Close(None) => Message::Close(None),
		WsMessage::Frame(_) => return None,
	})
}

impl<S: AsyncRead + AsyncWrite + Unpin> Stream for RpcSocket<S> {
	type Item = Result<Message, axum::Error>;

	fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
		loop {
			let next = ready!(Pin::new(&mut self.inner).poll_next(cx));
			// Tungstenite answers a close as it reads it, and writes nothing after: neither may
			// a held frame.
			if !matches!(next, Some(Ok(ref message)) if !message.is_close()) {
				self.closed = true;
			}
			match next {
				Some(Ok(message)) => {
					// Tungstenite answers a ping with a pong of the same payload, which it buffers
					// as it reads on.
					if let WsMessage::Ping(ref data) = message {
						self.handed += framed_length(&WsMessage::Pong(data.clone()));
					}
					if let Some(message) = incoming(message) {
						return Poll::Ready(Some(Ok(message)));
					}
				}
				Some(Err(err)) => return Poll::Ready(Some(Err(axum::Error::new(err)))),
				None => return Poll::Ready(None),
			}
		}
	}
}

impl<S: AsyncRead + AsyncWrite + Unpin> Sink<Message> for RpcSocket<S> {
	type Error = axum::Error;

	fn poll_ready(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
		ready!(self.poll_held(cx)).map_err(axum::Error::new)?;
		Pin::new(&mut self.inner).poll_ready(cx).map_err(axum::Error::new)
	}

	fn start_send(mut self: Pin<&mut Self>, item: Message) -> Result<(), Self::Error> {
		debug_assert!(self.held.is_empty(), "`poll_ready` writes every held frame");
		match outgoing(item).map_err(axum::Error::new)? {
			Outgoing::Frames(frames, data, opcode) => {
				if self.closed {
					return Err(axum::Error::new(WsError::Protocol(
						ProtocolError::SendAfterClosing,
					)));
				}
				// Held, the frames are kept beside what tungstenite has buffered: as tungstenite
				// refuses a message that would take its buffer past `max_write_buffer_size`, so
				// are they refused when they and that buffer would together pass it.
				let length: usize = frames.iter().map(Bytes::len).sum();
				if self.unwritten().saturating_add(length)
					> self.inner.get_config().max_write_buffer_size
				{
					let message = match opcode {
						Data::Text => WsMessage::Text(utf8(data).map_err(axum::Error::new)?),
						Data::Binary | Data::Continue | Data::Reserved(_) => {
							WsMessage::Binary(data)
						}
					};
					return Err(axum::Error::new(WsError::WriteBufferFull(Box::new(message))));
				}
				// Written by the next `poll_ready`, `poll_flush` or `poll_close`.
				self.held = frames;
				Ok(())
			}
			Outgoing::Message(message) => {
				if message.is_close() {
					self.closed = true;
				}
				let length = framed_length(&message);
				Pin::new(&mut self.inner).start_send(message).map_err(axum::Error::new)?;
				self.handed += length;
				Ok(())
			}
		}
	}

	fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
		ready!(self.poll_held(cx)).map_err(axum::Error::new)?;
		self.poll_flush_inner(cx).map_err(axum::Error::new)
	}

	fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
		if self.closed {
			// Frames that may no longer be written do not keep the connection from closing.
			self.held.clear();
		}
		ready!(self.poll_held(cx)).map_err(axum::Error::new)?;
		self.closed = true;
		Pin::new(&mut self.inner).poll_close(cx).map_err(axum::Error::new)
	}
}

#[cfg(test)]
mod tests {
	use futures::{SinkExt, StreamExt};
	use tokio::io::DuplexStream;
	use tokio_tungstenite::tungstenite::protocol::frame::Frame;

	use super::*;

	/// The payload a client reassembles from `frames`, and each frame's opcode and finality.
	fn reassemble(frames: &[Bytes]) -> (Vec<u8>, Vec<(OpCode, bool)>) {
		let mut payload = Vec::new();
		let mut heads = Vec::new();
		for pair in frames.chunks(2) {
			let mut cursor = io::Cursor::new(&pair[0]);
			let (header, length) = FrameHeader::parse(&mut cursor).unwrap().unwrap();
			assert_eq!(cursor.position() as usize, pair[0].len(), "a header is all its chunk");
			assert_eq!(length as usize, pair[1].len());
			assert!(pair[1].len() <= FRAME);
			assert!(header.mask.is_none(), "a server's frames are not masked");
			payload.extend_from_slice(&pair[1]);
			heads.push((header.opcode, header.is_final));
		}
		(payload, heads)
	}

	#[test]
	fn a_header_is_tungstenites() {
		for length in [DIRECT + 1, 65_535, 65_536, FRAME] {
			let data = Bytes::from(vec![3u8; length]);
			let ours = frames(&data, Data::Binary);
			let mut theirs = Vec::new();
			Frame::message(data.clone(), OpCode::Data(Data::Binary), true)
				.format(&mut theirs)
				.unwrap();
			assert_eq!([&ours[0][..], &ours[1][..]].concat(), theirs);
		}
	}

	#[test]
	fn a_message_up_to_direct_is_written_by_tungstenite() {
		let data = Bytes::from(vec![7u8; DIRECT]);
		assert!(matches!(
			outgoing(Message::Binary(data.clone())).unwrap(),
			Outgoing::Message(WsMessage::Binary(sent)) if sent == data
		));
		assert!(matches!(
			outgoing(Message::Text("hi".into())).unwrap(),
			Outgoing::Message(WsMessage::Text(sent)) if sent == "hi"
		));
	}

	#[test]
	fn a_longer_message_is_one_frame_of_its_own_bytes() {
		let data = Bytes::from(vec![7u8; DIRECT + 1]);
		let Outgoing::Frames(sent, ..) = outgoing(Message::Binary(data.clone())).unwrap() else {
			panic!("a message longer than DIRECT is written past tungstenite");
		};
		assert_eq!(sent[1].as_ptr(), data.as_ptr(), "the payload is not copied");
		let (payload, heads) = reassemble(&sent);
		assert_eq!(payload, data);
		assert_eq!(heads, vec![(OpCode::Data(Data::Binary), true)]);
	}

	#[test]
	fn a_message_longer_than_a_frame_is_fragmented_in_order() {
		let data: Bytes = (0..FRAME * 2 + 5).map(|i| i as u8).collect::<Vec<_>>().into();
		let (payload, heads) = reassemble(&frames(&data, Data::Binary));
		assert_eq!(payload, data);
		assert_eq!(
			heads,
			vec![
				(OpCode::Data(Data::Binary), false),
				(OpCode::Data(Data::Continue), false),
				(OpCode::Data(Data::Continue), true),
			]
		);
	}

	#[test]
	fn a_longer_text_message_is_fragmented_mid_character() {
		// Two-byte characters, so a frame boundary falls inside one.
		let text = "é".repeat(FRAME / 2 + 1);
		let Outgoing::Frames(sent, ..) = outgoing(Message::Text(text.as_str().into())).unwrap()
		else {
			panic!("a message longer than DIRECT is written past tungstenite");
		};
		let (payload, heads) = reassemble(&sent);
		assert_eq!(payload, text.as_bytes());
		assert_eq!(
			heads,
			vec![(OpCode::Data(Data::Text), false), (OpCode::Data(Data::Continue), true)]
		);
	}

	#[test]
	fn a_close_keeps_its_code_and_reason() {
		let sent = outgoing(Message::Close(Some(axum::extract::ws::CloseFrame {
			code: 4000,
			reason: "bye".into(),
		})))
		.unwrap();
		let Outgoing::Message(sent) = sent else {
			panic!("a close is written by tungstenite");
		};
		assert_eq!(
			sent,
			WsMessage::Close(Some(CloseFrame {
				code: CloseCode::from(4000),
				reason: "bye".into(),
			}))
		);
	}

	/// A server socket and a client with tungstenite's default limits, over a connection that
	/// holds `capacity` bytes, so that a longer write is taken in parts.
	async fn connected(
		capacity: usize,
	) -> (RpcSocket<DuplexStream>, WebSocketStream<DuplexStream>) {
		let (server, client) = tokio::io::duplex(capacity);
		let server =
			WebSocketStream::from_raw_socket(DirectIo::new(server), Role::Server, None).await;
		let client = WebSocketStream::from_raw_socket(client, Role::Client, None).await;
		(RpcSocket::new(server, None), client)
	}

	/// A message longer than [`DIRECT`] is refused, as tungstenite refuses one, when its frames
	/// would take the connection past `max_write_buffer_size`; one within it is written.
	#[tokio::test]
	async fn a_long_message_past_the_write_buffer_cap_is_refused() {
		let config = WebSocketConfig::default().write_buffer_size(0).max_write_buffer_size(100_000);
		let (server, client) = tokio::io::duplex(1 << 20);
		let server =
			WebSocketStream::from_raw_socket(DirectIo::new(server), Role::Server, Some(config))
				.await;
		let mut server = RpcSocket::new(server, None);
		let mut client = WebSocketStream::from_raw_socket(client, Role::Client, None).await;

		let over = pattern(100_000, 3);
		let err = server.send(Message::Binary(over.clone())).await.unwrap_err();
		let err = err.into_inner().downcast::<WsError>().unwrap();
		assert!(
			matches!(*err, WsError::WriteBufferFull(ref m) if **m == WsMessage::Binary(over)),
			"{err:?}"
		);

		let within = pattern(99_000, 4);
		server.send(Message::Binary(within.clone())).await.unwrap();
		assert_eq!(client.next().await.unwrap().unwrap(), WsMessage::Binary(within));
	}

	/// What tungstenite still buffers counts toward the cap: a long message that fits alone is
	/// refused behind a buffered one, and written once the buffer is flushed.
	#[tokio::test]
	async fn a_long_message_is_refused_when_it_and_the_buffer_pass_the_cap() {
		let config =
			WebSocketConfig::default().write_buffer_size(50_000).max_write_buffer_size(100_000);
		let (server, client) = tokio::io::duplex(1 << 20);
		let server =
			WebSocketStream::from_raw_socket(DirectIo::new(server), Role::Server, Some(config))
				.await;
		let mut server = RpcSocket::new(server, None);
		let mut client = WebSocketStream::from_raw_socket(client, Role::Client, None).await;

		// Below `write_buffer_size`, so tungstenite keeps it buffered until a flush.
		let small = pattern(40_000, 5);
		server.feed(Message::Binary(small.clone())).await.unwrap();
		assert!(server.unwritten() > 40_000);

		let long = pattern(70_000, 6);
		let err = server.feed(Message::Binary(long.clone())).await.unwrap_err();
		let err = err.into_inner().downcast::<WsError>().unwrap();
		assert!(matches!(*err, WsError::WriteBufferFull(_)), "{err:?}");

		server.flush().await.unwrap();
		assert_eq!(server.unwritten(), 0);
		server.send(Message::Binary(long.clone())).await.unwrap();
		assert_eq!(client.next().await.unwrap().unwrap(), WsMessage::Binary(small));
		assert_eq!(client.next().await.unwrap().unwrap(), WsMessage::Binary(long));
	}

	/// A connection that yields `input` and then nothing more, and takes no write.
	struct Stalled {
		input: io::Cursor<Vec<u8>>,
	}

	impl AsyncRead for Stalled {
		fn poll_read(
			mut self: Pin<&mut Self>,
			_: &mut Context<'_>,
			buf: &mut ReadBuf<'_>,
		) -> Poll<io::Result<()>> {
			let at = self.input.position() as usize;
			let rest = &self.input.get_ref()[at..];
			if rest.is_empty() {
				return Poll::Pending;
			}
			let n = rest.len().min(buf.remaining());
			buf.put_slice(&rest[..n]);
			self.input.set_position((at + n) as u64);
			Poll::Ready(Ok(()))
		}
	}

	impl AsyncWrite for Stalled {
		fn poll_write(
			self: Pin<&mut Self>,
			_: &mut Context<'_>,
			_: &[u8],
		) -> Poll<io::Result<usize>> {
			Poll::Pending
		}

		fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
			Poll::Pending
		}

		fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
			Poll::Pending
		}
	}

	/// The pongs tungstenite owes a client that pings without reading count toward the cap.
	#[tokio::test]
	async fn the_pongs_a_client_is_owed_count_toward_the_write_buffer_cap() {
		// Polled by hand, so tokio's cooperative budget must not run out mid-test.
		tokio::task::unconstrained(pongs_count_toward_the_cap()).await;
	}

	async fn pongs_count_toward_the_cap() {
		let mut input = Vec::new();
		for _ in 0..400 {
			let mut ping = Frame::ping(Bytes::from(vec![7; 125]));
			ping.header_mut().mask = Some([1, 2, 3, 4]);
			ping.format(&mut input).unwrap();
		}
		let config = WebSocketConfig::default().write_buffer_size(0).max_write_buffer_size(100_000);
		let io = Stalled {
			input: io::Cursor::new(input),
		};
		let server =
			WebSocketStream::from_raw_socket(DirectIo::new(io), Role::Server, Some(config)).await;
		let mut server = RpcSocket::new(server, None);
		let mut cx = Context::from_waker(futures::task::noop_waker_ref());
		let mut pings = 0;
		while let Poll::Ready(Some(message)) = Pin::new(&mut server).poll_next(&mut cx) {
			assert!(matches!(message.unwrap(), Message::Ping(_)));
			pings += 1;
		}
		assert_eq!(pings, 400);
		// Each pong is a two-byte header and the ping's payload.
		assert_eq!(server.unwritten(), 400 * 127);

		assert!(Pin::new(&mut server).poll_ready(&mut cx).is_ready());
		let err =
			Pin::new(&mut server).start_send(Message::Binary(pattern(70_000, 8))).unwrap_err();
		let err = err.into_inner().downcast::<WsError>().unwrap();
		assert!(matches!(*err, WsError::WriteBufferFull(_)), "{err:?}");
	}

	fn pattern(length: usize, seed: u8) -> Bytes {
		(0..length)
			.map(|i| (i as u8).wrapping_mul(31).wrapping_add(seed))
			.collect::<Vec<_>>()
			.into()
	}

	#[tokio::test]
	async fn messages_arrive_whole_and_in_order() {
		let (mut server, mut client) = connected(4096).await;
		let sent = vec![
			Message::Binary(pattern(10, 1)),
			Message::Binary(pattern(DIRECT * 3, 2)),
			Message::Text("small".into()),
			Message::Binary(pattern(FRAME + 100, 3)),
			Message::Text("é".repeat(DIRECT).as_str().into()),
			Message::Binary(pattern(DIRECT, 4)),
		];
		let expected = sent.clone();
		let writer = tokio::spawn(async move {
			// Fed without flushing between, as the buffered write loop does.
			for message in sent {
				server.feed(message).await.unwrap();
			}
			server.flush().await.unwrap();
			server
		});
		for message in expected {
			let received = client.next().await.unwrap().unwrap();
			match (message, received) {
				(Message::Binary(sent), WsMessage::Binary(received)) => assert!(sent == received),
				(Message::Text(sent), WsMessage::Text(received)) => {
					assert!(sent.as_str() == received.as_str())
				}
				(sent, received) => panic!("sent {sent:?}, received {received:?}"),
			}
		}
		writer.await.unwrap();
	}

	/// Everything the connection holds for `raw` to read now.
	fn read_available(raw: &mut DuplexStream, cx: &mut Context<'_>, into: &mut Vec<u8>) {
		let mut buf = [0u8; 4096];
		loop {
			let mut read = ReadBuf::new(&mut buf);
			match Pin::new(&mut *raw).poll_read(cx, &mut read) {
				Poll::Ready(Ok(())) if !read.filled().is_empty() => {
					into.extend_from_slice(read.filled())
				}
				Poll::Ready(_) | Poll::Pending => return,
			}
		}
	}

	#[tokio::test]
	async fn a_ping_during_a_long_frame_is_answered_after_it() {
		// Polled by hand, so tokio's cooperative budget must not run out mid-test.
		tokio::task::unconstrained(ping_during_a_long_frame()).await;
	}

	async fn ping_during_a_long_frame() {
		let (server, mut raw) = tokio::io::duplex(4096);
		let server =
			WebSocketStream::from_raw_socket(DirectIo::new(server), Role::Server, None).await;
		let mut server = RpcSocket::new(server, None);
		let mut cx = Context::from_waker(futures::task::noop_waker_ref());
		// The client's ping, masked as a client's frames are.
		let mut ping = Frame::ping(Bytes::from_static(b"mid"));
		ping.header_mut().mask = Some([1, 2, 3, 4]);
		let mut encoded = Vec::new();
		ping.format(&mut encoded).unwrap();
		tokio::io::AsyncWriteExt::write_all(&mut raw, &encoded).await.unwrap();
		// The frame fills the connection and is left part-written.
		let data = pattern(DIRECT * 16, 5);
		assert!(Pin::new(&mut server).poll_ready(&mut cx).is_ready());
		Pin::new(&mut server).start_send(Message::Binary(data.clone())).unwrap();
		assert!(Pin::new(&mut server).poll_flush(&mut cx).is_pending());
		// The client takes what was written, so the connection has room, and the server reads
		// the ping and answers it while the frame is still part-written.
		let mut received = Vec::new();
		read_available(&mut raw, &mut cx, &mut received);
		assert!(matches!(
			Pin::new(&mut server).poll_next(&mut cx),
			Poll::Ready(Some(Ok(Message::Ping(_))))
		));
		// Tungstenite writes its pong as it next reads.
		assert!(Pin::new(&mut server).poll_next(&mut cx).is_pending());
		// The rest is written as the client reads.
		while Pin::new(&mut server).poll_flush(&mut cx).is_pending() {
			read_available(&mut raw, &mut cx, &mut received);
		}
		read_available(&mut raw, &mut cx, &mut received);
		let mut client = tokio_tungstenite::tungstenite::WebSocket::from_raw_socket(
			io::Cursor::new(received),
			Role::Client,
			None,
		);
		assert!(client.read().unwrap() == WsMessage::Binary(data));
		assert_eq!(client.read().unwrap(), WsMessage::Pong(Bytes::from_static(b"mid")));
	}

	#[tokio::test]
	async fn closing_writes_held_frames_first() {
		let (mut server, mut client) = connected(4096).await;
		let data = pattern(DIRECT * 4, 6);
		let sent = data.clone();
		let writer = tokio::spawn(async move {
			server.feed(Message::Binary(sent)).await.unwrap();
			server.close().await.unwrap();
		});
		assert!(client.next().await.unwrap().unwrap() == WsMessage::Binary(data));
		assert!(matches!(client.next().await.unwrap().unwrap(), WsMessage::Close(_)));
		writer.await.unwrap();
	}

	#[tokio::test]
	async fn no_data_follows_a_close() {
		let (mut server, _client) = connected(1 << 20).await;
		server.send(Message::Close(None)).await.unwrap();
		assert!(server.send(Message::Binary(pattern(DIRECT * 2, 7))).await.is_err());
		assert!(server.send(Message::Binary(pattern(10, 8))).await.is_err());
	}

	#[tokio::test]
	async fn no_data_follows_a_close_received() {
		let (mut server, mut client) = connected(1 << 20).await;
		client.send(WsMessage::Close(None)).await.unwrap();
		assert!(matches!(server.next().await, Some(Ok(Message::Close(None)))));
		assert!(server.send(Message::Binary(pattern(DIRECT * 2, 9))).await.is_err());
	}
}
