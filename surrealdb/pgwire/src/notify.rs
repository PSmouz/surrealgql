//! Process-local PostgreSQL `LISTEN` / `NOTIFY` / `UNLISTEN` pub/sub broker and parser.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use dashmap::DashMap;
use surrealdb_pgsql::ast::expr::Expr;
use surrealdb_pgsql::ast::stmt::{ResTarget, SelectStmt, Statement};
use surrealdb_pgsql::{Lexer, TokenKind};
use surrealdb_types::{Variables, positional_param_name};
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::mpsc::{OwnedPermit, Sender};
use tokio::sync::{Mutex, OwnedMutexGuard};

use super::error::PgError;
use super::set_config::{TextArg, extract_text_arg, param_text};
use super::typing::{PgColumn, PgType};

/// The longest channel name, in bytes, as PostgreSQL's `NAMEDATALEN - 1`. A longer identifier
/// in `LISTEN`, `UNLISTEN` or `NOTIFY` is cut to it; a longer `pg_notify` channel is refused.
pub(crate) const MAX_CHANNEL_BYTES: usize = 63;

/// A payload must be shorter than this many bytes, as in PostgreSQL.
pub(crate) const MAX_PAYLOAD_BYTES: usize = 8000;

/// The most notifications waiting for one listening connection. A client that stops reading its
/// socket, or stays inside a transaction block, which holds its notifications until it ends,
/// holds at most this many. A notification is never dropped for want of room: a `NOTIFY` whose
/// notifications do not fit in the queue of every listener of their channels is refused with
/// `54000` (see [`NotifyBroker::reserve`]), as PostgreSQL refuses one when its notification
/// queue is full.
pub(crate) const LISTENER_QUEUE: usize = 1024;

/// The most channel and payload bytes one transaction may queue for delivery at `COMMIT`, and,
/// separately, the most its `LISTEN` and `UNLISTEN` actions may hold until then.
pub(crate) const MAX_PENDING_BYTES: usize = 8 * 1024 * 1024;

/// Refuse a notification PostgreSQL refuses: an empty or overlong channel name, or a payload of
/// [`MAX_PAYLOAD_BYTES`] or more.
pub(crate) fn check_notification(channel: &str, payload: &str) -> Result<(), PgError> {
	if channel.is_empty() {
		return Err(PgError::invalid_parameter_value("channel name cannot be empty"));
	}
	if channel.len() > MAX_CHANNEL_BYTES {
		return Err(PgError::invalid_parameter_value("channel name too long"));
	}
	if payload.len() >= MAX_PAYLOAD_BYTES {
		return Err(PgError::invalid_parameter_value("payload string too long"));
	}
	Ok(())
}

/// The notifications a transaction has sent, delivered in order at `COMMIT`. A notification
/// identical to one already queued in the transaction is folded into it, as in PostgreSQL, and
/// the queue holds at most [`MAX_PENDING_BYTES`] of channels and payloads.
#[derive(Default)]
pub(crate) struct PendingNotifications {
	queue: Vec<(String, String)>,
	seen: HashSet<(String, String)>,
	bytes: usize,
}

impl PendingNotifications {
	/// Queue a notification, refusing it with `54000` once the transaction's budget is spent.
	pub(crate) fn push(&mut self, channel: String, payload: String) -> Result<(), PgError> {
		let entry = (channel, payload);
		if self.seen.contains(&entry) {
			return Ok(());
		}
		let bytes = self.bytes + entry.0.len() + entry.1.len();
		if bytes > MAX_PENDING_BYTES {
			return Err(PgError::new("54000", "too many notifications in the NOTIFY queue"));
		}
		self.bytes = bytes;
		self.seen.insert(entry.clone());
		self.queue.push(entry);
		Ok(())
	}

	/// Take the queued notifications, in the order they were sent, leaving the queue empty.
	pub(crate) fn take(&mut self) -> Vec<(String, String)> {
		self.seen.clear();
		self.bytes = 0;
		std::mem::take(&mut self.queue)
	}

	pub(crate) fn clear(&mut self) {
		self.take();
	}

	/// The number of notifications queued.
	pub(crate) fn len(&self) -> usize {
		self.queue.len()
	}

	/// Drop every notification queued after the first `len`, as a rollback to a savepoint taken
	/// when `len` were queued does. A dropped notification may be queued again.
	pub(crate) fn truncate(&mut self, len: usize) {
		if len >= self.queue.len() {
			return;
		}
		for entry in self.queue.drain(len..) {
			self.bytes -= entry.0.len() + entry.1.len();
			self.seen.remove(&entry);
		}
	}
}

/// `name` cut to at most [`MAX_CHANNEL_BYTES`] bytes, at a character boundary, as PostgreSQL
/// truncates an identifier.
fn truncate_identifier(mut name: String) -> String {
	if name.len() > MAX_CHANNEL_BYTES {
		let mut end = MAX_CHANNEL_BYTES;
		while !name.is_char_boundary(end) {
			end -= 1;
		}
		name.truncate(end);
	}
	name
}

/// One asynchronous notification delivered to a listening backend (`NotificationResponse`, tag
/// `A`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Notification {
	pub pid: i32,
	/// The namespace and database the notification was sent in, which with `channel` name the
	/// subscription it was delivered for.
	pub ns: Option<String>,
	pub db: Option<String>,
	pub channel: String,
	pub payload: String,
}

type ChannelKey = (Option<String>, Option<String>, String);

/// A `LISTEN`, `UNLISTEN` or `UNLISTEN *` run inside a transaction block. The block's actions
/// change what the connection listens to only when it commits, applied in the order they ran,
/// as in PostgreSQL; a rollback of the block, or of a savepoint taken before one, drops it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ListenAction {
	Listen {
		ns: Option<String>,
		db: Option<String>,
		channel: String,
	},
	Unlisten {
		ns: Option<String>,
		db: Option<String>,
		channel: String,
	},
	UnlistenAll,
}

impl ListenAction {
	/// What holding the action is charged against [`MAX_PENDING_BYTES`]: its names and a fixed
	/// cost, so that repeating one action also spends the budget.
	fn cost(&self) -> usize {
		let names = match self {
			Self::Listen {
				ns,
				db,
				channel,
			}
			| Self::Unlisten {
				ns,
				db,
				channel,
			} => {
				ns.as_ref().map_or(0, String::len)
					+ db.as_ref().map_or(0, String::len)
					+ channel.len()
			}
			Self::UnlistenAll => 0,
		};
		std::mem::size_of::<Self>() + names
	}
}

/// The `LISTEN` and `UNLISTEN` actions a transaction has run, applied in order at `COMMIT`. They
/// hold at most [`MAX_PENDING_BYTES`], counted by [`ListenAction::cost`].
#[derive(Default)]
pub(crate) struct PendingListens {
	actions: Vec<ListenAction>,
	bytes: usize,
}

impl PendingListens {
	/// Hold an action, refusing it with `54000` once the transaction's budget is spent.
	pub(crate) fn push(&mut self, action: ListenAction) -> Result<(), PgError> {
		let bytes = self.bytes + action.cost();
		if bytes > MAX_PENDING_BYTES {
			return Err(PgError::new(
				"54000",
				"too many LISTEN and UNLISTEN commands in the transaction",
			));
		}
		self.bytes = bytes;
		self.actions.push(action);
		Ok(())
	}

	/// Take the held actions, in the order they ran, leaving none.
	pub(crate) fn take(&mut self) -> Vec<ListenAction> {
		self.bytes = 0;
		std::mem::take(&mut self.actions)
	}

	pub(crate) fn clear(&mut self) {
		self.take();
	}

	/// The number of actions held.
	pub(crate) fn len(&self) -> usize {
		self.actions.len()
	}

	/// Drop every action held after the first `len`, as a rollback to a savepoint taken when
	/// `len` were held does.
	pub(crate) fn truncate(&mut self, len: usize) {
		if len >= self.actions.len() {
			return;
		}
		for action in self.actions.drain(len..) {
			self.bytes -= action.cost();
		}
	}
}

/// Shared broker routing `NOTIFY` messages to every listening connection in the same database.
#[derive(Default)]
pub(crate) struct NotifyBroker {
	channels: DashMap<ChannelKey, HashMap<i32, Sender<Notification>>>,
	/// Held by a connection while it notifies or listens: from reserving the recipients of its
	/// notifications, through the commit of the transaction that sent them, until they are sent
	/// and the transaction's `LISTEN` and `UNLISTEN` actions applied. Those take effect in the
	/// order their transactions commit, so a listener receives every notification committed
	/// after its `LISTEN` commits.
	commit_order: Arc<Mutex<()>>,
}

impl NotifyBroker {
	/// Wait for the turn of this connection to notify or listen; see `commit_order`.
	pub(crate) async fn commit_order(&self) -> OwnedMutexGuard<()> {
		Arc::clone(&self.commit_order).lock_owned().await
	}

	/// Register `pid` as a listener on `(ns, db, channel)`.
	pub(crate) fn listen(
		&self,
		ns: Option<&str>,
		db: Option<&str>,
		channel: &str,
		pid: i32,
		tx: Sender<Notification>,
	) {
		let key = (ns.map(str::to_owned), db.map(str::to_owned), channel.to_owned());
		self.channels.entry(key).or_default().insert(pid, tx);
	}

	/// Unregister `pid` from `(ns, db, channel)`.
	pub(crate) fn unlisten(&self, ns: Option<&str>, db: Option<&str>, channel: &str, pid: i32) {
		let key = (ns.map(str::to_owned), db.map(str::to_owned), channel.to_owned());
		let remove_key = if let Some(mut entry) = self.channels.get_mut(&key) {
			entry.remove(&pid);
			entry.is_empty()
		} else {
			false
		};
		if remove_key {
			self.channels.remove_if(&key, |_, map| map.is_empty());
		}
	}

	/// Unregister `pid` from every channel across all namespaces and databases.
	pub(crate) fn unlisten_all(&self, pid: i32) {
		let mut empty_keys = Vec::new();
		for mut entry in self.channels.iter_mut() {
			entry.value_mut().remove(&pid);
			if entry.value().is_empty() {
				empty_keys.push(entry.key().clone());
			}
		}
		for key in empty_keys {
			self.channels.remove_if(&key, |_, map| map.is_empty());
		}
	}

	/// Apply one `LISTEN`, `UNLISTEN` or `UNLISTEN *` of backend `pid`, whose notifications go
	/// to `tx`.
	pub(crate) fn apply(&self, action: &ListenAction, pid: i32, tx: &Sender<Notification>) {
		match action {
			ListenAction::Listen {
				ns,
				db,
				channel,
			} => self.listen(ns.as_deref(), db.as_deref(), channel, pid, tx.clone()),
			ListenAction::Unlisten {
				ns,
				db,
				channel,
			} => self.unlisten(ns.as_deref(), db.as_deref(), channel, pid),
			ListenAction::UnlistenAll => self.unlisten_all(pid),
		}
	}

	/// Whether backend `pid` listens to the channel `notification` was sent on. A notification
	/// is written to a client only if it does when the notification is written, as in
	/// PostgreSQL, so one queued before an `UNLISTEN` took effect is not delivered.
	pub(crate) fn is_listening(&self, notification: &Notification, pid: i32) -> bool {
		let key = (notification.ns.clone(), notification.db.clone(), notification.channel.clone());
		self.channels.get(&key).is_some_and(|listeners| listeners.contains_key(&pid))
	}

	/// Reserve, for each of `notifications`, `(channel, payload)` pairs that backend `sender_pid`
	/// sends in `(ns, db)`, a place in the queue of every listener of its channel, as the
	/// listeners are when this runs. The sender itself is a listener as it will be once its
	/// `pending` `LISTEN` and `UNLISTEN` actions apply, with its notifications going to `own`.
	///
	/// Refused with `54000` when the queue of any listener lacks the room for all the
	/// notifications that go to it; nothing is reserved then. A listener whose connection has
	/// ended receives nothing and is unregistered.
	pub(crate) fn reserve(
		&self,
		ns: Option<&str>,
		db: Option<&str>,
		sender_pid: i32,
		notifications: &[(String, String)],
		own: &Sender<Notification>,
		pending: &[ListenAction],
	) -> Result<NotifyDelivery, PgError> {
		let mut sends = Vec::new();
		for (channel, payload) in notifications {
			let key = (ns.map(str::to_owned), db.map(str::to_owned), channel.clone());
			let mut listeners = Vec::new();
			let mut own_listens = false;
			let mut closed = Vec::new();
			if let Some(registered) = self.channels.get(&key) {
				for (pid, tx) in registered.iter() {
					if tx.is_closed() {
						closed.push(*pid);
					} else if *pid == sender_pid {
						own_listens = true;
					} else {
						listeners.push(tx.clone());
					}
				}
			}
			for pid in closed {
				self.unlisten(ns, db, channel, pid);
			}
			for action in pending {
				match action {
					ListenAction::Listen {
						ns,
						db,
						channel,
					} if (ns, db, channel) == (&key.0, &key.1, &key.2) => own_listens = true,
					ListenAction::Unlisten {
						ns,
						db,
						channel,
					} if (ns, db, channel) == (&key.0, &key.1, &key.2) => own_listens = false,
					ListenAction::UnlistenAll => own_listens = false,
					ListenAction::Listen {
						..
					}
					| ListenAction::Unlisten {
						..
					} => {}
				}
			}
			if own_listens {
				listeners.push(own.clone());
			}
			let notification = Notification {
				pid: sender_pid,
				ns: key.0,
				db: key.1,
				channel: key.2,
				payload: payload.clone(),
			};
			for tx in listeners {
				match tx.try_reserve_owned() {
					Ok(permit) => sends.push((permit, notification.clone())),
					Err(TrySendError::Full(_)) => {
						return Err(PgError::new(
							"54000",
							"too many notifications in the NOTIFY queue",
						)
						.with_detail(format!(
							"A listening session holds {LISTENER_QUEUE} notifications it has not received."
						)));
					}
					Err(TrySendError::Closed(_)) => {}
				}
			}
		}
		Ok(NotifyDelivery {
			sends,
		})
	}
}

/// Notifications with a place reserved for each in the queue of every listener it goes to, by
/// [`NotifyBroker::reserve`]. Dropping it unsent releases the places.
pub(crate) struct NotifyDelivery {
	sends: Vec<(OwnedPermit<Notification>, Notification)>,
}

impl NotifyDelivery {
	/// Deliver the notifications, to each listener in the order they were sent.
	pub(crate) fn send(self) {
		for (permit, notification) in self.sends {
			permit.send(notification);
		}
	}
}

/// A parsed `LISTEN`, `UNLISTEN`, `NOTIFY`, or `SELECT pg_notify(...)` command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum NotifyOp {
	Listen(String),
	/// `Some(channel)` for `UNLISTEN channel`, `None` for `UNLISTEN *`.
	Unlisten(Option<String>),
	Notify {
		channel: String,
		payload: String,
	},
	/// Standalone `SELECT pg_notify(channel, payload)`.
	PgNotify(PgNotifyCall),
}

/// A whole-statement `SELECT [pg_catalog.]pg_notify(channel, payload) [AS alias]` whose
/// arguments are each a string literal, `NULL` or a positional parameter, with any casts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PgNotifyCall {
	pub(crate) channel: TextArg,
	pub(crate) payload: TextArg,
	/// The label of the result column: `pg_notify`, or the alias.
	pub(crate) column: String,
}

impl PgNotifyCall {
	/// The highest `$n` the call reads, or zero.
	pub(crate) fn param_count(&self) -> usize {
		let n = |arg: &TextArg| match arg {
			TextArg::Param(n) => *n,
			TextArg::Literal(_) | TextArg::Null => 0,
		};
		n(&self.channel).max(n(&self.payload))
	}

	/// The type of each parameter, for `ParameterDescription`: the type the client declared, or
	/// `text` (25), which both arguments of `pg_notify` are.
	pub(crate) fn parameter_oids(&self, declared: &[i32]) -> Result<Vec<i32>, PgError> {
		let count = self.param_count();
		if count == 0 {
			return Ok(Vec::new());
		}
		crate::conn::check_param_count(count)?;
		Ok((0..count)
			.map(|i| declared.get(i).copied().filter(|oid| *oid != 0).unwrap_or(25))
			.collect())
	}

	/// The result column: one `void`.
	pub(crate) fn columns(&self) -> [PgColumn; 1] {
		[PgColumn {
			name: self.column.clone(),
			ty: PgType::Void,
			typmod: -1,
		}]
	}

	/// The channel and payload the call sends, with each `$n` read from `vars`. A NULL argument
	/// is empty, as PostgreSQL's `pg_notify` reads it; a parameter `vars` does not hold is
	/// refused with `42P02`.
	pub(crate) fn resolve(&self, vars: &Variables) -> Result<(String, String), PgError> {
		let text = |arg: &TextArg| match arg {
			TextArg::Literal(s) => Ok(s.clone()),
			TextArg::Null => Ok(String::new()),
			TextArg::Param(n) => match vars.get(&positional_param_name(*n)) {
				None => Err(PgError::new("42P02", format!("there is no parameter ${n}"))),
				value => Ok(param_text(value).unwrap_or_default()),
			},
		};
		Ok((text(&self.channel)?, text(&self.payload)?))
	}
}

/// Recognise a whole-statement `pg_notify` call (see [`PgNotifyCall`]). A call whose arguments
/// are computed, or that is part of a larger statement, is not one: the planner refuses it.
fn parse_pg_notify_call(sql: &str) -> Option<PgNotifyCall> {
	if !sql.as_bytes().windows(9).any(|w| w.eq_ignore_ascii_case(b"pg_notify")) {
		return None;
	}
	let stmts = surrealdb_pgsql::parse_statements(sql).ok()?;
	let [Statement::Select(select)] = stmts.as_slice() else {
		return None;
	};
	let SelectStmt {
		with: None,
		distinct: None,
		targets,
		from,
		where_clause: None,
		group_by,
		having: None,
		window,
		order_by,
		limit: None,
		offset: None,
		locking,
		set_op: None,
		group: None,
		..
	} = select.as_ref()
	else {
		return None;
	};
	if !from.is_empty()
		|| !group_by.is_empty()
		|| !window.is_empty()
		|| !order_by.is_empty()
		|| !locking.is_empty()
	{
		return None;
	}
	let [
		ResTarget {
			expr,
			alias,
			..
		},
	] = targets.as_slice()
	else {
		return None;
	};
	let Expr::FunctionCall {
		name,
		args,
		distinct: false,
		filter: None,
		over: None,
		order_by,
		..
	} = expr
	else {
		return None;
	};
	let is_pg_notify = match name.parts.as_slice() {
		[f] => f.eq_ignore_ascii_case("pg_notify"),
		[schema, f] => {
			schema.eq_ignore_ascii_case("pg_catalog") && f.eq_ignore_ascii_case("pg_notify")
		}
		_ => false,
	};
	let [channel, payload] = args.as_slice() else {
		return None;
	};
	if !is_pg_notify || !order_by.is_empty() {
		return None;
	}
	Some(PgNotifyCall {
		channel: extract_text_arg(channel)?,
		payload: extract_text_arg(payload)?,
		column: alias.clone().unwrap_or_else(|| "pg_notify".to_owned()),
	})
}

/// Parse a comment-stripped SQL statement into a [`NotifyOp`] if it is `LISTEN`, `UNLISTEN`,
/// `NOTIFY`, or standalone `SELECT pg_notify(...)`.
pub(crate) fn parse_notify_op(text: &str) -> Option<NotifyOp> {
	let trimmed = text.trim().trim_end_matches(';').trim();
	if trimmed.is_empty() {
		return None;
	}
	if let Some(call) = parse_pg_notify_call(trimmed) {
		return Some(NotifyOp::PgNotify(call));
	}
	let (head, rest) = split_keyword(trimmed)?;
	if head.eq_ignore_ascii_case("LISTEN") {
		let (channel, tail) = parse_pg_ident(rest.trim())?;
		if tail.trim().is_empty() {
			return Some(NotifyOp::Listen(truncate_identifier(channel)));
		}
		return None;
	}
	if head.eq_ignore_ascii_case("UNLISTEN") {
		let rest = rest.trim();
		if rest == "*" {
			return Some(NotifyOp::Unlisten(None));
		}
		let (channel, tail) = parse_pg_ident(rest)?;
		if tail.trim().is_empty() {
			return Some(NotifyOp::Unlisten(Some(truncate_identifier(channel))));
		}
		return None;
	}
	if head.eq_ignore_ascii_case("NOTIFY") {
		let (channel, tail) = parse_pg_ident(rest.trim())?;
		let channel = truncate_identifier(channel);
		let tail = tail.trim();
		if tail.is_empty() {
			return Some(NotifyOp::Notify {
				channel,
				payload: String::new(),
			});
		}
		let after_comma = tail.strip_prefix(',')?.trim();
		let (payload, after_str) = parse_pg_string(after_comma)?;
		if after_str.trim().is_empty() {
			return Some(NotifyOp::Notify {
				channel,
				payload,
			});
		}
		return None;
	}
	None
}

fn split_keyword(s: &str) -> Option<(&str, &str)> {
	let end = s.find(|c: char| !c.is_ascii_alphanumeric() && c != '_').unwrap_or(s.len());
	if end == 0 {
		return None;
	}
	Some((&s[..end], &s[end..]))
}

/// Parse one PostgreSQL identifier: unquoted folds to ASCII lowercase; double-quoted preserves case
/// and unescapes `""`.
pub(crate) fn parse_pg_ident(s: &str) -> Option<(String, &str)> {
	if let Some(rest) = s.strip_prefix('"') {
		let mut out = String::new();
		let mut chars = rest.char_indices().peekable();
		while let Some((idx, ch)) = chars.next() {
			if ch == '"' {
				if let Some(&(_, '"')) = chars.peek() {
					chars.next();
					out.push('"');
				} else {
					if out.is_empty() {
						return None;
					}
					return Some((out, &rest[idx + 1..]));
				}
			} else {
				out.push(ch);
			}
		}
		None
	} else {
		let first = s.chars().next()?;
		if !(first.is_ascii_alphabetic() || first == '_') {
			return None;
		}
		let end = s
			.find(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == '$'))
			.unwrap_or(s.len());
		Some((s[..end].to_ascii_lowercase(), &s[end..]))
	}
}

/// Read the PostgreSQL string literal, `'...'` or `E'...'`, at the start of `s` with the SQL
/// front end's lexer, which decodes the escapes of an escape string, giving its value and the
/// text after it. `None` when `s` begins with no such literal or with a malformed one; a text
/// holding a malformed literal is refused by the SQL front end with the lexer's error.
fn parse_pg_string(s: &str) -> Option<(String, &str)> {
	if !(s.starts_with('\'') || s.starts_with("E'") || s.starts_with("e'")) {
		return None;
	}
	let mut lexer = Lexer::new(s);
	let TokenKind::StringConstant(value) = lexer.next_token().ok()?.kind else {
		return None;
	};
	Some((value, s.get(lexer.pos() as usize..)?))
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn a_multi_byte_character_across_a_prefix_is_no_match() {
		assert_eq!(parse_notify_op("SELECT pg_notifé()"), None);
		assert_eq!(parse_notify_op("SELECT pg_catalog.pg_notié()"), None);
	}

	#[test]
	fn parses_listen_unlisten_notify_and_pg_notify() {
		assert_eq!(parse_notify_op("LISTEN My_Chan;"), Some(NotifyOp::Listen("my_chan".into())));
		assert_eq!(
			parse_notify_op("LISTEN \"MixedCase\""),
			Some(NotifyOp::Listen("MixedCase".into()))
		);
		assert_eq!(parse_notify_op("UNLISTEN *"), Some(NotifyOp::Unlisten(None)));
		assert_eq!(
			parse_notify_op("UNLISTEN orders"),
			Some(NotifyOp::Unlisten(Some("orders".into())))
		);
		assert_eq!(
			parse_notify_op("NOTIFY orders"),
			Some(NotifyOp::Notify {
				channel: "orders".into(),
				payload: String::new(),
			})
		);
		assert_eq!(
			parse_notify_op("NOTIFY orders, 'it''s ready'"),
			Some(NotifyOp::Notify {
				channel: "orders".into(),
				payload: "it's ready".into(),
			})
		);
		assert_eq!(
			parse_notify_op("SELECT pg_notify('orders', 'hello');"),
			Some(NotifyOp::PgNotify(PgNotifyCall {
				channel: TextArg::Literal("orders".into()),
				payload: TextArg::Literal("hello".into()),
				column: "pg_notify".into(),
			}))
		);
		assert_eq!(
			parse_notify_op("SELECT pg_catalog.pg_notify($1::text, NULL) AS sent"),
			Some(NotifyOp::PgNotify(PgNotifyCall {
				channel: TextArg::Param(1),
				payload: TextArg::Null,
				column: "sent".into(),
			}))
		);
		// A call over computed arguments, or one of several targets or per row, is no
		// whole-statement call.
		for sql in [
			"SELECT pg_notify('ch', 'a' || 'b')",
			"SELECT 1, pg_notify('ch', 'x')",
			"SELECT pg_notify('ch', payload) FROM pending",
			"SELECT pg_notify('ch')",
			"SELECT other.pg_notify('ch', 'x')",
		] {
			assert_eq!(parse_notify_op(sql), None, "{sql}");
		}
	}

	#[test]
	fn a_pg_notify_call_resolves_its_parameters_and_reads_null_as_empty() {
		let call = PgNotifyCall {
			channel: TextArg::Param(1),
			payload: TextArg::Param(2),
			column: "pg_notify".into(),
		};
		assert_eq!(call.param_count(), 2);
		assert_eq!(call.parameter_oids(&[]).unwrap(), [25, 25]);
		assert_eq!(call.parameter_oids(&[1043]).unwrap(), [1043, 25]);
		let mut vars = Variables::new();
		vars.insert(positional_param_name(1), surrealdb_types::Value::String("ch".into()));
		assert_eq!(call.resolve(&vars).unwrap_err().code, "42P02");
		vars.insert(positional_param_name(2), surrealdb_types::Value::Null);
		assert_eq!(call.resolve(&vars).unwrap(), ("ch".to_owned(), String::new()));
	}

	#[test]
	fn escape_string_payloads_decode_as_postgresql_does() {
		let payload = |sql: &str| match parse_notify_op(sql) {
			Some(NotifyOp::Notify {
				payload,
				..
			}) => Some(payload),
			Some(NotifyOp::PgNotify(PgNotifyCall {
				payload: TextArg::Literal(payload),
				..
			})) => Some(payload),
			_ => None,
		};
		for (literal, decoded) in [
			(r"E'\x41'", "A"),
			(r"E'\101\60'", "A0"),
			(r"E'\b\f\n\r\t'", "\u{8}\u{c}\n\r\t"),
			(r"E'é\U0001F600'", "\u{e9}\u{1F600}"),
			(r"E'\q\\\''", "q\\'"),
			(r"e'it''s'", "it's"),
			(r"'\x41'", r"\x41"),
		] {
			assert_eq!(
				payload(&format!("NOTIFY ch, {literal}")),
				Some(decoded.to_owned()),
				"{literal}"
			);
			assert_eq!(
				payload(&format!("SELECT pg_notify('ch', {literal})")),
				Some(decoded.to_owned()),
				"{literal}"
			);
		}
		assert_eq!(
			parse_notify_op(r"SELECT pg_notify(E'\x63h', 'p')"),
			Some(NotifyOp::PgNotify(PgNotifyCall {
				channel: TextArg::Literal("ch".into()),
				payload: TextArg::Literal("p".into()),
				column: "pg_notify".into(),
			}))
		);
		// A malformed literal is left to the SQL front end, which refuses the text.
		for literal in [r"E'\u12'", r"E'\0'", r"E'\uD800'", r"E'open"] {
			assert_eq!(payload(&format!("NOTIFY ch, {literal}")), None, "{literal}");
			assert_eq!(payload(&format!("SELECT pg_notify('ch', {literal})")), None, "{literal}");
		}
	}

	/// Send one notification from backend `sender`, which listens to nothing, as an autocommit
	/// `NOTIFY` does.
	fn notify(
		broker: &NotifyBroker,
		ns: Option<&str>,
		db: Option<&str>,
		channel: &str,
		sender: i32,
		payload: &str,
	) -> Result<(), PgError> {
		use tokio::sync::mpsc;

		let (own, _) = mpsc::channel(1);
		broker
			.reserve(ns, db, sender, &[(channel.to_owned(), payload.to_owned())], &own, &[])
			.map(NotifyDelivery::send)
	}

	#[test]
	fn broker_routes_and_cleans_up_listeners() {
		use tokio::sync::mpsc::channel;

		let broker = NotifyBroker::default();
		let (tx1, mut rx1) = channel(LISTENER_QUEUE);
		let (tx2, mut rx2) = channel(LISTENER_QUEUE);

		broker.listen(Some("ns"), Some("db"), "events", 10, tx1);
		broker.listen(Some("ns"), Some("db"), "events", 20, tx2);
		notify(&broker, Some("ns"), Some("db"), "events", 99, "payload1").unwrap();

		let n1 = rx1.try_recv().expect("listener 1 receives notification");
		let n2 = rx2.try_recv().expect("listener 2 receives notification");
		assert_eq!(n1.pid, 99);
		assert_eq!(n1.channel, "events");
		assert_eq!(n1.payload, "payload1");
		assert_eq!(n1, n2);

		broker.unlisten(Some("ns"), Some("db"), "events", 10);
		notify(&broker, Some("ns"), Some("db"), "events", 99, "payload2").unwrap();
		assert!(rx1.try_recv().is_err());
		assert_eq!(rx2.try_recv().unwrap().payload, "payload2");

		broker.unlisten_all(20);
		notify(&broker, Some("ns"), Some("db"), "events", 99, "payload3").unwrap();
		assert!(rx2.try_recv().is_err());

		// A listener whose connection ended is unregistered by the next notification.
		let (tx3, rx3) = channel(LISTENER_QUEUE);
		broker.listen(Some("ns"), Some("db"), "events", 30, tx3);
		drop(rx3);
		notify(&broker, Some("ns"), Some("db"), "events", 99, "payload4").unwrap();
		assert!(broker.channels.is_empty());
	}

	#[test]
	fn a_full_listener_queue_refuses_the_notification_and_drops_none() {
		use tokio::sync::mpsc::channel;

		let broker = NotifyBroker::default();
		let (tx, mut rx) = channel(LISTENER_QUEUE);
		let (other, mut other_rx) = channel(LISTENER_QUEUE);
		broker.listen(None, None, "ch", 1, tx);
		broker.listen(None, None, "ch", 3, other);
		for i in 0..LISTENER_QUEUE {
			notify(&broker, None, None, "ch", 2, &i.to_string()).unwrap();
		}
		// Listener 3 drains its queue; listener 1 does not.
		while other_rx.try_recv().is_ok() {}
		let refused = notify(&broker, None, None, "ch", 2, "overflow").unwrap_err();
		assert_eq!(refused.code, "54000");
		// A refused notification reaches no listener, the one with room included.
		assert!(other_rx.try_recv().is_err());

		// A commit's notifications are reserved together: when the last one does not fit, none
		// is sent.
		let _ = rx.try_recv().unwrap();
		let (own, _) = channel(1);
		let batch = [("ch".to_owned(), "a".to_owned()), ("ch".to_owned(), "b".to_owned())];
		assert_eq!(broker.reserve(None, None, 2, &batch, &own, &[]).err().unwrap().code, "54000");
		assert!(other_rx.try_recv().is_err());

		// Every notification sent before the refusal is still waiting, in order, and the
		// listener stays registered.
		let mut received = vec![];
		while let Ok(notification) = rx.try_recv() {
			received.push(notification.payload);
		}
		assert_eq!(received, (1..LISTENER_QUEUE).map(|i| i.to_string()).collect::<Vec<_>>());
		notify(&broker, None, None, "ch", 2, "after").unwrap();
		assert_eq!(rx.try_recv().unwrap().payload, "after");
		assert_eq!(other_rx.try_recv().unwrap().payload, "after");
	}

	#[test]
	fn the_sender_is_a_listener_as_its_pending_actions_leave_it() {
		use tokio::sync::mpsc::channel;

		let broker = NotifyBroker::default();
		let (own, mut own_rx) = channel(LISTENER_QUEUE);
		let listen = ListenAction::Listen {
			ns: None,
			db: None,
			channel: "ch".into(),
		};
		let batch = [("ch".to_owned(), "p".to_owned())];
		broker.reserve(None, None, 1, &batch, &own, std::slice::from_ref(&listen)).unwrap().send();
		assert_eq!(own_rx.try_recv().unwrap().payload, "p");

		broker.listen(None, None, "ch", 1, own.clone());
		broker.reserve(None, None, 1, &batch, &own, &[ListenAction::UnlistenAll]).unwrap().send();
		assert!(own_rx.try_recv().is_err());
		broker.reserve(None, None, 1, &batch, &own, &[]).unwrap().send();
		assert_eq!(own_rx.try_recv().unwrap().payload, "p");
	}

	#[test]
	fn notifications_are_refused_or_cut_as_postgresql_does() {
		let long = "c".repeat(100);
		assert_eq!(
			parse_notify_op(&format!("LISTEN {long}")),
			Some(NotifyOp::Listen("c".repeat(MAX_CHANNEL_BYTES)))
		);
		assert_eq!(
			parse_notify_op(&format!("NOTIFY {long}, 'x'")),
			Some(NotifyOp::Notify {
				channel: "c".repeat(MAX_CHANNEL_BYTES),
				payload: "x".into(),
			})
		);
		assert!(check_notification("ch", &"p".repeat(MAX_PAYLOAD_BYTES - 1)).is_ok());
		assert_eq!(
			check_notification("ch", &"p".repeat(MAX_PAYLOAD_BYTES)).unwrap_err().code,
			"22023"
		);
		assert_eq!(check_notification(&long, "").unwrap_err().code, "22023");
		assert_eq!(check_notification("", "").unwrap_err().code, "22023");
	}

	#[test]
	fn a_transaction_queues_each_notification_once_within_a_budget() {
		let mut pending = PendingNotifications::default();
		pending.push("a".into(), "1".into()).unwrap();
		pending.push("b".into(), "1".into()).unwrap();
		pending.push("a".into(), "1".into()).unwrap();
		assert_eq!(pending.take(), vec![("a".into(), "1".into()), ("b".into(), "1".into())]);

		let payload = "p".repeat(MAX_PAYLOAD_BYTES - 1);
		let mut refused = None;
		for i in 0..=MAX_PENDING_BYTES / payload.len() + 1 {
			if let Err(err) = pending.push(i.to_string(), payload.clone()) {
				refused = Some(err);
				break;
			}
		}
		assert_eq!(refused.expect("budget is enforced").code, "54000");
		pending.clear();
		pending.push("a".into(), payload).unwrap();
	}

	#[test]
	fn a_transaction_holds_listen_actions_in_order_within_a_budget() {
		let listen = |channel: &str| ListenAction::Listen {
			ns: Some("ns".into()),
			db: Some("db".into()),
			channel: channel.into(),
		};
		let mut pending = PendingListens::default();
		pending.push(listen("a")).unwrap();
		pending.push(ListenAction::UnlistenAll).unwrap();
		pending.push(listen("a")).unwrap();
		pending.truncate(2);
		assert_eq!(pending.len(), 2);
		assert_eq!(pending.take(), vec![listen("a"), ListenAction::UnlistenAll]);

		// Repeating one action spends the budget too.
		let mut refused = None;
		for _ in 0..=MAX_PENDING_BYTES / listen("a").cost() + 1 {
			if let Err(err) = pending.push(listen("a")) {
				refused = Some(err);
				break;
			}
		}
		assert_eq!(refused.expect("budget is enforced").code, "54000");
		// A rollback to a savepoint gives back what the dropped actions held.
		pending.truncate(0);
		pending.push(listen("a")).unwrap();
	}
}
