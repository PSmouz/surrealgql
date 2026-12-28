//! Per-client-address rate limiting for the HTTP authentication endpoints.
//!
//! [`auth_rate_limit_middleware`] guards `POST /signin` and `POST /signup`
//! with a token-bucket limiter, running before the authentication layer so
//! a limited request is rejected before any credential verification —
//! including the HTTP Basic check the auth layer performs — or any other
//! downstream work. Requests with other methods or paths, CORS preflights
//! included, pass through untouched.
//!
//! The limiter keys on the client address for the request, resolved by
//! [`request_key`] and reduced to a per-client key by [`derive_key`]: only
//! the last element of a comma-separated chain is used (appending proxies
//! add the address they observed at the end, so earlier elements are
//! client-supplied), the element must parse as an IP address, and IPv6
//! addresses are grouped by their /64 prefix so rotating within a
//! routinely-delegated prefix cannot mint fresh buckets. Both endpoints draw
//! from one bucket per key, so signin and signup attempts share a budget.
//!
//! For every `--client-ip` strategy except `Forwarded` the address is the
//! one already resolved into the [`ExtractClientIP`] extension (the same
//! value carried in `Session::ip`). `Forwarded` is the exception: it resolves
//! `Session::ip` from the *first* forwarded element, which a client can
//! supply, so the limiter re-reads the raw header and keys on its last
//! element — the one appended by the proxy in front of this server.
//!
//! Requests without a derivable key — `--client-ip none`, an embedder
//! serving the router without socket connect-info, or a header value that
//! is not an IP address — are not limited: a shared fallback bucket would
//! let a single abuser exhaust the budget for every client at once. A
//! deployment therefore only gains protection for requests whose configured
//! address source yields one address per client; the header strategies are
//! only as trustworthy as the proxy that sets the header.
//!
//! The tracking store is written by unauthenticated callers, so it is a
//! bounded cache ([`crate::cnf::HTTP_AUTH_RATE_LIMIT_MAX_TRACKED_CLIENTS`]
//! entries): at capacity, tracking a new address evicts an existing entry in
//! O(1) rather than growing the store or scanning it. Eviction restores the
//! evicted address's full burst, so the configured sustained rate binds an
//! address only while it stays resident — a caller able to cycle more
//! distinct keys than the capacity is bounded by the store's turnover
//! instead.

use std::net::{IpAddr, Ipv6Addr, SocketAddr};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use axum::extract::Request;
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use http::Method;
use quick_cache::sync::Cache;
use web_time::Instant;

use super::AppState;
use super::client_ip::{self, ClientIp, ExtractClientIP};
use crate::cnf;
use crate::ntw::error::Error as NetError;

/// Minimum interval between `warn!`-level reports for one address. Repeated
/// denials inside the window log at `debug!` so a sustained attack cannot
/// flood the log with one warning per refilled token.
const WARN_SUPPRESS_WINDOW: Duration = Duration::from_secs(60);

/// Outcome of a rate-limit check.
enum Decision {
	Allowed,
	Limited {
		/// Seconds until the next attempt will be admitted.
		retry_after_secs: u64,
		/// Whether this denial should be reported at `warn!` level: set at
		/// most once per [`WARN_SUPPRESS_WINDOW`] per address.
		warn: bool,
	},
}

struct Bucket {
	/// Remaining budget, in attempts. Refilled continuously at the
	/// configured rate, capped at the configured burst.
	tokens: f64,
	/// When `tokens` was last brought up to date.
	refilled: Instant,
	/// When this address was last reported at `warn!` level.
	last_warned: Option<Instant>,
}

struct AuthRateLimiter {
	/// Bounded per-address bucket store. Eviction at capacity is O(1) and
	/// always makes room, so a key miss never scans the store and admission
	/// never depends on how full it is.
	buckets: Cache<IpAddr, Arc<Mutex<Bucket>>>,
	/// Bucket capacity, in attempts.
	burst: f64,
	/// Refill rate, in attempts per second.
	per_sec: f64,
}

impl AuthRateLimiter {
	fn new(burst: u32, per_minute: u32, max_tracked: usize) -> Self {
		Self {
			buckets: Cache::new(max_tracked),
			burst: f64::from(burst),
			per_sec: f64::from(per_minute) / 60.0,
		}
	}

	/// Refill the key's bucket up to `now`, then take one token if available.
	fn check_at(&self, key: IpAddr, now: Instant) -> Decision {
		let bucket = self
			.buckets
			.get_or_insert_with(&key, || {
				Ok::<_, std::convert::Infallible>(Arc::new(Mutex::new(Bucket {
					tokens: self.burst,
					refilled: now,
					last_warned: None,
				})))
			})
			.expect("bucket construction is infallible");
		// A poisoned lock only means another thread panicked mid-update; the
		// bucket state is still a valid snapshot, so recover it.
		let mut bucket = bucket.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
		let elapsed = now.saturating_duration_since(bucket.refilled).as_secs_f64();
		bucket.tokens = (bucket.tokens + elapsed * self.per_sec).min(self.burst);
		bucket.refilled = now;
		if bucket.tokens >= 1.0 {
			bucket.tokens -= 1.0;
			Decision::Allowed
		} else {
			let retry_after_secs = ((1.0 - bucket.tokens) / self.per_sec).ceil().max(1.0) as u64;
			let warn = bucket
				.last_warned
				.is_none_or(|at| now.saturating_duration_since(at) >= WARN_SUPPRESS_WINDOW);
			if warn {
				bucket.last_warned = Some(now);
			}
			Decision::Limited {
				retry_after_secs,
				warn,
			}
		}
	}
}

/// Derives the limiter key from the address string resolved by the
/// `--client-ip` strategy.
///
/// Header strategies can carry a comma-separated chain in which every
/// element except the last is client-supplied (an appending proxy adds the
/// address it observed at the end), so only the last element is used. The
/// element must parse as an IP address (an optional port is accepted, and a
/// v4-mapped IPv6 address is reduced to its IPv4 form); anything else yields
/// no key. IPv6 addresses key on their /64 prefix, the unit routinely
/// delegated to a single client.
fn derive_key(raw: &str) -> Option<IpAddr> {
	let candidate = raw.rsplit(',').next()?.trim();
	let ip = candidate
		.parse::<IpAddr>()
		.or_else(|_| candidate.parse::<SocketAddr>().map(|addr| addr.ip()))
		.ok()?;
	Some(match ip {
		IpAddr::V4(v4) => IpAddr::V4(v4),
		IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
			Some(v4) => IpAddr::V4(v4),
			None => {
				let s = v6.segments();
				IpAddr::V6(Ipv6Addr::new(s[0], s[1], s[2], s[3], 0, 0, 0, 0))
			}
		},
	})
}

/// Resolves the limiter key for `request`, or `None` when the configured
/// address source yields nothing that parses as an IP address.
///
/// Every strategy but `Forwarded` is read from the [`ExtractClientIP`]
/// extension inserted by [`super::client_ip::client_ip_middleware`], which
/// must run earlier in the middleware stack. `Forwarded` resolves
/// `Session::ip` from the first forwarded element, which a client can supply,
/// so the key is taken from the last element of the raw header instead.
fn request_key(request: &Request) -> Option<IpAddr> {
	let strategy = request.extensions().get::<AppState>().map(|state| state.client_ip);
	if let Some(ClientIp::Forwarded) = strategy {
		let raw = request.headers().get(http::header::FORWARDED)?.to_str().ok()?;
		return client_ip::parse_forwarded_for_last(raw).as_deref().and_then(derive_key);
	}
	request
		.extensions()
		.get::<ExtractClientIP>()
		.and_then(|ExtractClientIP(ip)| ip.as_deref())
		.and_then(derive_key)
}

/// Process-wide limiter shared by `/signin` and `/signup`. `None` when
/// disabled by configuration. Configuration is read once, on first use,
/// like every other `cnf` static.
static LIMITER: LazyLock<Option<AuthRateLimiter>> = LazyLock::new(|| {
	if !*cnf::HTTP_AUTH_RATE_LIMIT_ENABLED {
		return None;
	}
	let burst = *cnf::HTTP_AUTH_RATE_LIMIT_BURST;
	let per_minute = *cnf::HTTP_AUTH_RATE_LIMIT_PER_MINUTE;
	let max_tracked = *cnf::HTTP_AUTH_RATE_LIMIT_MAX_TRACKED_CLIENTS;
	if burst == 0 || per_minute == 0 || max_tracked == 0 {
		return None;
	}
	Some(AuthRateLimiter::new(burst, per_minute, max_tracked))
});

/// Admit or reject one authentication attempt from `key` against `endpoint`
/// (`"signin"` / `"signup"`, used only for logging). Returns
/// `Err(NetError::TooManyRequests)` when the address has exhausted its
/// budget.
fn check(limiter: &AuthRateLimiter, key: IpAddr, endpoint: &str) -> Result<(), NetError> {
	match limiter.check_at(key, Instant::now()) {
		Decision::Allowed => Ok(()),
		Decision::Limited {
			retry_after_secs,
			warn,
		} => {
			if warn {
				warn!("Rate limiting authentication attempts from '{key}' on /{endpoint}");
			} else {
				debug!("Rate limited authentication attempt from '{key}' on /{endpoint}");
			}
			Err(NetError::TooManyRequests(retry_after_secs))
		}
	}
}

/// Per-request rate-limiting context recorded by [`auth_rate_limit_middleware`]
/// for downstream RPC handlers (`POST /rpc` and WebSocket `/rpc` upgrades).
///
/// Carrying the resolved client key and the budget the middleware already
/// charged for this request (e.g. the sign-in budget for an
/// `Authorization: Basic` header) lets `POST /rpc` and WebSocket `/rpc`
/// enforce the same per-address authentication budget without re-deriving the
/// client IP from spoofable session fields or double-charging a budget the
/// HTTP layer already spent a token from.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct RequestRateLimit {
	pub(crate) key: Option<IpAddr>,
	pub(crate) charged: Option<&'static str>,
}

/// Monotonic generation counter for [`WsRateLimitGuard`] entries so a guard drop
/// only ever removes the exact entry it inserted.
static WS_CONNECTION_GEN: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

/// Active WebSocket connection keys resolved at the HTTP upgrade boundary by
/// [`auth_rate_limit_middleware`]. Keyed by the `Websocket` instance address
/// (`usize`) paired with a unique generation token (`u64`), and removed when
/// the connection closes via [`WsRateLimitGuard`].
static WS_CONNECTION_KEYS: LazyLock<dashmap::DashMap<usize, (u64, Option<IpAddr>)>> =
	LazyLock::new(dashmap::DashMap::new);

/// Guard that registers a WebSocket connection's resolved rate-limit key for
/// its lifetime and removes the entry when dropped.
pub(crate) struct WsRateLimitGuard {
	ws_key: usize,
	generation: Option<u64>,
}

impl WsRateLimitGuard {
	pub(crate) fn new(ws_key: usize, ctx: Option<RequestRateLimit>) -> Self {
		let generation = ctx.map(|ctx| {
			let generation = WS_CONNECTION_GEN.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
			WS_CONNECTION_KEYS.insert(ws_key, (generation, ctx.key));
			generation
		});
		Self {
			ws_key,
			generation,
		}
	}
}

impl Drop for WsRateLimitGuard {
	fn drop(&mut self) {
		if let Some(generation) = self.generation {
			WS_CONNECTION_KEYS.remove_if(&self.ws_key, |_, (g, _)| *g == generation);
		}
	}
}

pub(crate) fn has_ws_connection_key(ws_key: usize) -> bool {
	WS_CONNECTION_KEYS.contains_key(&ws_key)
}

/// Throttles `POST /signin` and `POST /signup` per client address before the
/// authentication layer performs any credential verification for the
/// request. Every other method and path — CORS preflights included — passes
/// through untouched.
pub(super) async fn auth_rate_limit_middleware(mut request: Request, next: Next) -> Response {
	let key = request_key(&request);
	match admit(&request, key) {
		Ok(charged) => {
			request.extensions_mut().insert(RequestRateLimit {
				key,
				charged,
			});
			next.run(request).await
		}
		Err(err) => err.into_response(),
	}
}

/// The throttled authentication endpoint a path belongs to. The cookie
/// variants share their token counterparts' endpoint, so both spend one budget.
/// Refreshing and signing out verify a refresh key, so they spend the sign-in
/// budget too.
fn auth_endpoint(path: &str) -> Option<&'static str> {
	match path {
		"/signin"
		| "/signin/cookie"
		| "/refresh/cookie"
		| "/signout"
		| "/surrealdb.protocol.rpc.v1.SurrealDBService/Signin"
		| "/surrealdb.protocol.rpc.v1.SurrealDBService/RefreshTokens"
		| "/surrealdb.protocol.rpc.v1.SurrealDBService/RevokeTokens" => Some("signin"),
		"/signup" | "/signup/cookie" | "/surrealdb.protocol.rpc.v1.SurrealDBService/Signup" => {
			Some("signup")
		}
		_ => None,
	}
}

/// The throttled authentication endpoint an RPC method belongs to.
#[allow(clippy::wildcard_enum_match_arm)]
pub(crate) fn rpc_auth_endpoint(method: surrealdb_rpc::Method) -> Option<&'static str> {
	match method {
		surrealdb_rpc::Method::Signin
		| surrealdb_rpc::Method::Refresh
		| surrealdb_rpc::Method::Revoke => Some("signin"),
		surrealdb_rpc::Method::Signup => Some("signup"),
		_ => None,
	}
}

/// Applies the authentication rate limiter to a parsed HTTP `POST /rpc` call.
///
/// Every auth endpoint draws from the same per-address bucket, so an HTTP
/// request costs one token. If [`auth_rate_limit_middleware`] already charged
/// this request (for instance for an `Authorization: Basic` header), the call
/// is admitted without spending a second token, whichever RPC method it names.
pub(crate) fn admit_http_rpc(
	ctx: Option<RequestRateLimit>,
	session_ip: Option<&str>,
	method: surrealdb_rpc::Method,
) -> Result<(), NetError> {
	let Some(endpoint) = rpc_auth_endpoint(method) else {
		return Ok(());
	};
	if ctx.is_some_and(|c| c.charged.is_some()) {
		return Ok(());
	}
	let Some(limiter) = LIMITER.as_ref() else {
		return Ok(());
	};
	let key = match ctx {
		Some(c) => c.key,
		None => session_ip.and_then(derive_key),
	};
	let Some(key) = key else {
		return Ok(());
	};
	check(limiter, key, endpoint)
}

/// Applies the authentication rate limiter to a WebSocket RPC message.
///
/// Uses the client key recorded at the HTTP upgrade boundary for `ws_key` (via
/// [`WsRateLimitGuard`]), or falls back to `fallback_session_ip` when the
/// connection was constructed directly without the HTTP upgrade path (e.g. in
/// unit tests).
pub(crate) fn admit_ws_rpc(
	ws_key: usize,
	endpoint: &str,
	fallback_session_ip: Option<&str>,
) -> Result<(), surrealdb_types::Error> {
	let Some(limiter) = LIMITER.as_ref() else {
		return Ok(());
	};
	let key = match WS_CONNECTION_KEYS.get(&ws_key) {
		Some(entry) => entry.value().1,
		None => fallback_session_ip.and_then(derive_key),
	};
	let Some(key) = key else {
		return Ok(());
	};
	check(limiter, key, endpoint).map_err(|err| {
		surrealdb_types::Error::not_allowed(
			err.to_string(),
			Some(surrealdb_types::NotAllowedError::Auth(surrealdb_types::AuthError::InvalidAuth)),
		)
	})
}

fn has_basic_auth(request: &Request) -> bool {
	request
		.headers()
		.get(http::header::AUTHORIZATION)
		.and_then(|v| v.as_bytes().get(..6))
		.is_some_and(|p| p.eq_ignore_ascii_case(b"basic "))
}

/// Applies the limiter to `request` when it is an authentication attempt with
/// a derivable client address and the limiter is enabled. Every other request
/// is admitted untouched.
fn admit(request: &Request, key: Option<IpAddr>) -> Result<Option<&'static str>, NetError> {
	let Some(limiter) = LIMITER.as_ref() else {
		return Ok(None);
	};
	let endpoint = if request.method() == Method::POST
		&& let Some(ep) = auth_endpoint(request.uri().path())
	{
		ep
	} else if has_basic_auth(request) {
		"signin"
	} else {
		return Ok(None);
	};
	let Some(key) = key else {
		return Ok(None);
	};
	check(limiter, key, endpoint)?;
	Ok(Some(endpoint))
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn cookie_routes_share_their_counterparts_budget() {
		assert_eq!(auth_endpoint("/signin/cookie"), auth_endpoint("/signin"));
		assert_eq!(auth_endpoint("/signup/cookie"), auth_endpoint("/signup"));
		assert!(auth_endpoint("/signin/cookie").is_some());
		assert_eq!(auth_endpoint("/refresh/cookie"), auth_endpoint("/signin"));
		assert_eq!(auth_endpoint("/signout"), auth_endpoint("/signin"));
		assert_eq!(
			auth_endpoint("/surrealdb.protocol.rpc.v1.SurrealDBService/Signin"),
			auth_endpoint("/signin")
		);
		assert_eq!(
			auth_endpoint("/surrealdb.protocol.rpc.v1.SurrealDBService/RefreshTokens"),
			auth_endpoint("/signin")
		);
		assert_eq!(
			auth_endpoint("/surrealdb.protocol.rpc.v1.SurrealDBService/RevokeTokens"),
			auth_endpoint("/signin")
		);
		assert_eq!(
			auth_endpoint("/surrealdb.protocol.rpc.v1.SurrealDBService/Signup"),
			auth_endpoint("/signup")
		);
		assert_eq!(auth_endpoint("/signin/other"), None);
	}

	#[test]
	fn ws_rate_limit_guard_scopes_removal_to_owned_generation_and_skips_none() {
		let ws_key = 0xdead_beef_usize;
		// `None` context never inserts into or removes from the map.
		let none_guard = WsRateLimitGuard::new(ws_key, None);
		assert!(!has_ws_connection_key(ws_key));
		drop(none_guard);

		let first = WsRateLimitGuard::new(
			ws_key,
			Some(RequestRateLimit {
				key: Some(ip("10.0.0.1")),
				charged: None,
			}),
		);
		let second = WsRateLimitGuard::new(
			ws_key,
			Some(RequestRateLimit {
				key: Some(ip("10.0.0.2")),
				charged: None,
			}),
		);
		// Dropping the superseded guard must not remove the active guard's entry.
		drop(first);
		assert_eq!(
			WS_CONNECTION_KEYS.get(&ws_key).map(|e| e.value().1),
			Some(Some(ip("10.0.0.2")))
		);
		// Dropping the active guard removes its entry.
		drop(second);
		assert!(!has_ws_connection_key(ws_key));
	}

	#[test]
	fn rpc_auth_methods_map_to_auth_endpoints() {
		assert_eq!(rpc_auth_endpoint(surrealdb_rpc::Method::Signin), Some("signin"));
		assert_eq!(rpc_auth_endpoint(surrealdb_rpc::Method::Refresh), Some("signin"));
		assert_eq!(rpc_auth_endpoint(surrealdb_rpc::Method::Revoke), Some("signin"));
		assert_eq!(rpc_auth_endpoint(surrealdb_rpc::Method::Signup), Some("signup"));
		assert_eq!(rpc_auth_endpoint(surrealdb_rpc::Method::Ping), None);
		assert_eq!(rpc_auth_endpoint(surrealdb_rpc::Method::Query), None);
		assert_eq!(rpc_auth_endpoint(surrealdb_rpc::Method::Authenticate), None);
	}

	fn ip(s: &str) -> IpAddr {
		s.parse().unwrap()
	}

	#[test]
	fn allows_burst_then_limits_with_retry_after() {
		let l = AuthRateLimiter::new(3, 60, 16);
		let now = Instant::now();
		for i in 0..3 {
			assert!(matches!(l.check_at(ip("1.2.3.4"), now), Decision::Allowed), "attempt {i}");
		}
		match l.check_at(ip("1.2.3.4"), now) {
			Decision::Limited {
				retry_after_secs,
				warn,
			} => {
				assert_eq!(retry_after_secs, 1);
				assert!(warn);
			}
			Decision::Allowed => panic!("fourth attempt within the burst window must be limited"),
		}
		// Subsequent denials inside the suppression window do not warn.
		assert!(matches!(
			l.check_at(ip("1.2.3.4"), now),
			Decision::Limited {
				warn: false,
				..
			}
		));
	}

	#[test]
	fn budget_refills_over_time() {
		let l = AuthRateLimiter::new(2, 60, 16);
		let now = Instant::now();
		for _ in 0..2 {
			assert!(matches!(l.check_at(ip("9.9.9.9"), now), Decision::Allowed));
		}
		assert!(matches!(l.check_at(ip("9.9.9.9"), now), Decision::Limited { .. }));
		assert!(matches!(
			l.check_at(ip("9.9.9.9"), now + Duration::from_secs(1)),
			Decision::Allowed
		));
	}

	#[test]
	fn buckets_are_per_address() {
		let l = AuthRateLimiter::new(1, 60, 16);
		let now = Instant::now();
		assert!(matches!(l.check_at(ip("1.1.1.1"), now), Decision::Allowed));
		assert!(matches!(l.check_at(ip("1.1.1.1"), now), Decision::Limited { .. }));
		assert!(matches!(l.check_at(ip("2.2.2.2"), now), Decision::Allowed));
	}

	#[test]
	fn warns_at_most_once_per_suppression_window() {
		let l = AuthRateLimiter::new(1, 60, 16);
		let t0 = Instant::now();
		assert!(matches!(l.check_at(ip("3.3.3.3"), t0), Decision::Allowed));
		// First denial warns and starts the suppression window.
		assert!(matches!(
			l.check_at(ip("3.3.3.3"), t0),
			Decision::Limited {
				warn: true,
				..
			}
		));
		// A token refills and is spent again; the following denial is still
		// inside the window, so it must not warn — admission does not end
		// the window.
		let t1 = t0 + Duration::from_secs(2);
		assert!(matches!(l.check_at(ip("3.3.3.3"), t1), Decision::Allowed));
		assert!(matches!(
			l.check_at(ip("3.3.3.3"), t1),
			Decision::Limited {
				warn: false,
				..
			}
		));
		// Past the window, the next denial warns again.
		let t2 = t0 + Duration::from_secs(61);
		assert!(matches!(l.check_at(ip("3.3.3.3"), t2), Decision::Allowed));
		assert!(matches!(
			l.check_at(ip("3.3.3.3"), t2),
			Decision::Limited {
				warn: true,
				..
			}
		));
	}

	#[test]
	fn ipv6_addresses_share_a_slash64_bucket() {
		let a = derive_key("2001:db8:1:2:aaaa::1").unwrap();
		let b = derive_key("2001:db8:1:2::beef").unwrap();
		assert_eq!(a, b, "addresses inside one /64 must share a key");
		let c = derive_key("2001:db8:1:3::1").unwrap();
		assert_ne!(a, c, "addresses in different /64s must not share a key");

		// Rotating the low 64 bits cannot mint fresh budgets.
		let l = AuthRateLimiter::new(1, 60, 16);
		let now = Instant::now();
		assert!(matches!(l.check_at(a, now), Decision::Allowed));
		assert!(matches!(l.check_at(b, now), Decision::Limited { .. }));
	}

	#[test]
	fn derive_key_uses_only_the_last_chain_element() {
		// An appending proxy puts the address it observed last; everything
		// before it is client-supplied and must not affect the key.
		assert_eq!(derive_key("6.6.6.6, 7.7.7.7"), Some(ip("7.7.7.7")));
		assert_eq!(derive_key("1.1.1.1, 2.2.2.2, 7.7.7.7"), Some(ip("7.7.7.7")));
		// Rotating a spoofed prefix therefore always lands on one bucket.
		let l = AuthRateLimiter::new(1, 60, 16);
		let now = Instant::now();
		let first = derive_key("1.1.1.1, 9.9.9.9").unwrap();
		let second = derive_key("1.1.1.2, 9.9.9.9").unwrap();
		assert!(matches!(l.check_at(first, now), Decision::Allowed));
		assert!(matches!(l.check_at(second, now), Decision::Limited { .. }));
	}

	#[test]
	fn forwarded_key_comes_from_the_proxy_appended_element() {
		// `Forwarded` carries the client-supplied element first, so the key
		// must come from the element the proxy appended.
		let key = client_ip::parse_forwarded_for_last("for=1.1.1.1, for=9.9.9.9")
			.as_deref()
			.and_then(derive_key);
		assert_eq!(key, Some(ip("9.9.9.9")));
		// Rotating the spoofed prefix therefore always lands on one bucket.
		let spoofed = client_ip::parse_forwarded_for_last("for=1.1.1.2, for=9.9.9.9")
			.as_deref()
			.and_then(derive_key);
		assert_eq!(spoofed, key);
		// A quoted v6 identifier keys on its /64 prefix.
		let v6 = client_ip::parse_forwarded_for_last(r#"for="[2001:db8:1:2::1]:443""#)
			.as_deref()
			.and_then(derive_key);
		assert_eq!(v6, Some(ip("2001:db8:1:2::")));
	}

	#[test]
	fn derive_key_parses_addresses_and_rejects_garbage() {
		assert_eq!(derive_key("1.2.3.4"), Some(ip("1.2.3.4")));
		assert_eq!(derive_key(" 1.2.3.4 "), Some(ip("1.2.3.4")));
		assert_eq!(derive_key("1.2.3.4:5555"), Some(ip("1.2.3.4")));
		assert_eq!(derive_key("[2001:db8::1]:443"), Some(ip("2001:db8::")));
		// A v4-mapped v6 address keys as its v4 form.
		assert_eq!(derive_key("::ffff:1.2.3.4"), Some(ip("1.2.3.4")));
		assert_eq!(derive_key("not-an-ip"), None);
		assert_eq!(derive_key(""), None);
		assert_eq!(derive_key("unknown, also-unknown"), None);
	}

	#[test]
	fn tracking_is_bounded_at_capacity() {
		let l = AuthRateLimiter::new(1, 60, 4);
		let now = Instant::now();
		// Far more distinct addresses than the cap: every request still gets
		// a decision and the store never grows past its capacity.
		for i in 0..64u8 {
			let key = IpAddr::V4(std::net::Ipv4Addr::new(10, 0, 0, i));
			assert!(matches!(l.check_at(key, now), Decision::Allowed));
		}
		assert!(l.buckets.len() <= 4, "store grew past capacity: {}", l.buckets.len());
		// The most recently tracked address is still resident, so its spent
		// bucket keeps denying instead of being recreated with a fresh burst.
		assert!(matches!(l.check_at(ip("10.0.0.63"), now), Decision::Limited { .. }));
	}

	#[test]
	fn has_basic_auth_handles_multibyte_utf8_at_prefix_boundary() {
		let make_req = |auth: &str| {
			http::Request::builder()
				.header(http::header::AUTHORIZATION, auth)
				.body(axum::body::Body::empty())
				.unwrap()
		};
		assert!(has_basic_auth(&make_req("Basic dXNlcjpwYXNz")));
		assert!(has_basic_auth(&make_req("basic dXNlcjpwYXNz")));
		// Byte index 6 falls inside the two-byte UTF-8 sequence for U+00E9.
		assert!(!has_basic_auth(&make_req("Basic\u{00e9}")));
		assert!(!has_basic_auth(&make_req("Bearer token")));
	}
}
