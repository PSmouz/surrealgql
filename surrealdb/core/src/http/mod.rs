#[cfg(all(feature = "http", not(target_family = "wasm")))]
use std::collections::HashMap;
#[cfg(all(feature = "http", not(target_family = "wasm")))]
use std::sync::{Arc, Mutex, PoisonError};

#[cfg(feature = "http")]
use anyhow::Result;
#[cfg(all(feature = "http", not(target_family = "wasm")))]
use http::HeaderMap;
#[cfg(feature = "http")]
use http::Method;
#[cfg(all(feature = "http", not(target_family = "wasm")))]
use reqwest::redirect::{Action, Attempt};
#[cfg(feature = "http")]
use reqwest::{Client, RequestBuilder};
#[cfg(feature = "http")]
use url::Url;

#[cfg(feature = "http")]
use crate::dbs::capabilities::{NetTarget, Targets};
#[cfg(feature = "http")]
use crate::http::config::HttpConfig;
#[cfg(all(feature = "http", not(target_family = "wasm")))]
use crate::net::{ActivePort, FilteringResolver, NetFilter};

/// The knobs every outbound client is built from. Not gated on the `http`
/// feature: the JWKS fetch client reads them under `jwks` alone, where the
/// client below is absent.
pub(crate) mod config;

#[cfg(all(feature = "http", not(target_family = "wasm")))]
type RedirectFn = dyn Fn(Attempt) -> Action + Send + Sync;

/// Upper bound on the number of port-bound clients kept alive at once. A
/// request whose initial port finds the cache full is served by a client that
/// is built for that request alone, so the cache never grows past this size
/// however many distinct ports are requested.
#[cfg(all(feature = "http", not(target_family = "wasm")))]
const PORT_SCOPED_CACHE_CAPACITY: usize = 32;

/// Builds clients bound to one destination port, used when `deny_net`
/// contains port-specific IP rules (`<ip>:<port>`).
///
/// The resolver only sees a hostname, so it learns the port being connected to
/// from an [`ActivePort`] fixed at client construction. A client is therefore
/// bound to exactly one port for its whole life and is shared by every request
/// whose initial port matches, keeping its connection pool. Because that port
/// can never change, a redirect to a different port is refused rather than
/// followed: following it would connect under the wrong port's rules.
#[cfg(all(feature = "http", not(target_family = "wasm")))]
struct PortScopedClients {
	filter: Arc<NetFilter>,
	config: HttpConfig,
	headers: HeaderMap,
	policy: Arc<RedirectFn>,
	cache: Mutex<HashMap<Option<u16>, Client>>,
}

#[cfg(all(feature = "http", not(target_family = "wasm")))]
impl PortScopedClients {
	fn client_for(&self, port: Option<u16>) -> Result<Client> {
		let mut cache = self.cache.lock().unwrap_or_else(PoisonError::into_inner);
		if let Some(client) = cache.get(&port) {
			return Ok(client.clone());
		}
		let client = build_reqwest_client(
			Arc::clone(&self.filter),
			&self.config,
			self.headers.clone(),
			Arc::clone(&self.policy),
			Some(Arc::new(ActivePort::new(port))),
		)?;
		if cache.len() < PORT_SCOPED_CACHE_CAPACITY {
			cache.insert(port, client.clone());
		}
		Ok(client)
	}
}

#[cfg(all(feature = "http", not(target_family = "wasm")))]
fn build_reqwest_client(
	filter: Arc<NetFilter>,
	config: &HttpConfig,
	headers: HeaderMap,
	policy: Arc<RedirectFn>,
	active_port: Option<Arc<ActivePort>>,
) -> Result<Client> {
	use std::time::Duration;

	use reqwest::redirect::Policy;

	let filter_for_redirect = Arc::clone(&filter);
	let port_for_redirect = active_port.as_ref().map(Arc::clone);
	let max_redirects = config.max_http_redirects;
	let redirect_function = move |attempt: Attempt| {
		if attempt.previous().len() >= max_redirects {
			return attempt.stop();
		}

		// Re-validate the redirect target against allow/deny rules using the
		// same port-aware logic as `check_allowed_net`, so that port-specific
		// rules (e.g. `deny_net = ["example.com:6379"]`) are enforced on every
		// hop in the redirect chain.
		let url = attempt.url();
		let host = match url.host() {
			Some(h) => h,
			None => {
				let url_str = url.to_string();
				return attempt.error(crate::err::Error::InvalidUrl(url_str));
			}
		};
		let port = url.port_or_known_default();
		let target = NetTarget::Host(NetTarget::canonical_host(host), port);

		if !filter_for_redirect.allow.matches(&target) || filter_for_redirect.deny.matches(&target)
		{
			return attempt
				.error(crate::dbs::capabilities::Error::NetTargetNotAllowed(target.to_string()));
		}

		// A port-bound client resolves every connection under its fixed port,
		// so a hop to another port cannot be judged correctly and is refused.
		if let Some(active_port) = &port_for_redirect
			&& active_port.get() != port
		{
			return attempt
				.error(crate::dbs::capabilities::Error::NetTargetNotAllowed(target.to_string()));
		}

		policy(attempt)
	};

	let resolver = match active_port {
		Some(active_port) => FilteringResolver::with_active_port(filter, active_port),
		None => FilteringResolver::from_net_filter(filter),
	};

	Ok(Client::builder()
		.pool_idle_timeout(Duration::from_secs(config.http_idle_timeout_secs))
		.pool_max_idle_per_host(config.max_http_idle_connections_per_host)
		.connect_timeout(Duration::from_secs(config.http_connect_timeout_secs))
		.tcp_keepalive(Some(Duration::from_secs(60)))
		.http2_keep_alive_interval(Some(Duration::from_secs(30)))
		.http2_keep_alive_timeout(Duration::from_secs(10))
		.redirect(Policy::custom(redirect_function))
		.dns_resolver(resolver)
		.default_headers(headers)
		.build()?)
}

/// Cloning a client shares its connection pool and its per-port clients.
#[cfg(feature = "http")]
#[derive(Clone)]
pub struct HttpClient {
	client: Client,
	#[cfg(all(test, not(target_family = "wasm")))]
	filter: Arc<NetFilter>,
	#[cfg(not(target_family = "wasm"))]
	port_scoped: Option<Arc<PortScopedClients>>,
}

#[cfg(feature = "http")]
impl HttpClient {
	#[cfg(not(target_family = "wasm"))]
	pub(crate) fn new(
		allow: Targets<NetTarget>,
		deny: Targets<NetTarget>,
		config: &HttpConfig,
	) -> Result<Self> {
		Self::new_with_redirect_policy(allow, deny, config, |policy| policy.follow())
	}

	#[cfg(not(target_family = "wasm"))]
	pub(crate) fn new_with_redirect_policy<F>(
		allow: Targets<NetTarget>,
		deny: Targets<NetTarget>,
		config: &HttpConfig,
		policy: F,
	) -> Result<Self>
	where
		F: Fn(Attempt) -> Action + Send + Sync + 'static,
	{
		use anyhow::Context as _;
		use http::HeaderValue;
		use http::header::USER_AGENT;

		let filter = Arc::new(NetFilter {
			allow,
			deny,
		});

		let value = HeaderValue::from_str(&config.surrealdb_user_agent)
			.context("Invalid user agent string")?;

		let mut headers = HeaderMap::new();
		headers.insert(USER_AGENT, value);

		#[cfg(test)]
		let test_filter = Arc::clone(&filter);

		let policy: Arc<RedirectFn> = Arc::new(policy);
		let port_scoped = filter.has_port_specific_ip_deny().then(|| {
			Arc::new(PortScopedClients {
				filter: Arc::clone(&filter),
				config: config.clone(),
				headers: headers.clone(),
				policy: Arc::clone(&policy),
				cache: Mutex::new(HashMap::new()),
			})
		});

		let client = build_reqwest_client(filter, config, headers, policy, None)?;

		Ok(HttpClient {
			client,
			#[cfg(test)]
			filter: test_filter,
			port_scoped,
		})
	}

	/// On `wasm32` the client cannot enforce network capabilities itself: the
	/// `fetch` runtime exposes no DNS-resolver hook and no redirect-policy
	/// control (unlike the native `reqwest` client, which installs a
	/// `FilteringResolver` and a per-hop `redirect::Policy`). Enforcement
	/// therefore lives entirely in
	/// [`Context::check_allowed_net`](crate::ctx::Context), which validates the
	/// initial request URL's host against `allow`/`deny` before the request is
	/// made. Redirect hops are followed transparently by the runtime and are
	/// NOT re-validated — see the WASM exception in `SECURITY_GUIDE.md` §11.
	/// `allow`/`deny` are accepted for signature parity with the native
	/// constructor.
	///
	/// The configured `User-Agent` is still applied — reqwest's wasm client
	/// merges client default headers into every request, and the Workers `fetch`
	/// runtime (unlike a browser) permits setting it — so hosts that reject
	/// requests lacking a `User-Agent`, such as the GitHub API, are reachable.
	#[cfg(target_family = "wasm")]
	// `allow`/`deny` are unused here by design, as documented above: they are
	// taken by value so this constructor's signature matches the native one.
	#[allow(clippy::needless_pass_by_value)]
	pub(crate) fn new(
		allow: Targets<NetTarget>,
		deny: Targets<NetTarget>,
		config: &HttpConfig,
	) -> Result<Self> {
		let _ = allow;
		let _ = deny;
		let client = Client::builder().user_agent(config.surrealdb_user_agent.as_str()).build()?;
		Ok(HttpClient {
			client,
		})
	}

	/// Starts a request. When port-specific IP deny rules are configured the
	/// request goes through a client bound to the URL's port, and a failure to
	/// build that client is returned as an error: the shared client cannot
	/// enforce those rules, so it is never used as a fallback.
	pub fn request(&self, method: Method, url: Url) -> Result<RequestBuilder> {
		#[cfg(not(target_family = "wasm"))]
		if let Some(port_scoped) = &self.port_scoped {
			let client = port_scoped.client_for(url.port_or_known_default())?;
			return Ok(client.request(method, url));
		}
		Ok(self.client.request(method, url))
	}

	#[cfg(all(test, not(target_family = "wasm")))]
	pub(crate) fn net_filter(&self) -> &crate::net::NetFilter {
		&self.filter
	}
}

#[cfg(all(test, feature = "http", not(target_family = "wasm")))]
mod tests {
	use std::io::{Read, Write};
	use std::net::{Ipv4Addr, TcpListener};

	use url::Host;

	use super::*;

	fn port_deny_client() -> HttpClient {
		let denied = NetTarget::Host(Host::Ipv4(Ipv4Addr::new(10, 255, 255, 1)), Some(6379));
		HttpClient::new(Targets::All, Targets::from(denied), &HttpConfig::default())
			.expect("client builds")
	}

	fn cached_clients(client: &HttpClient) -> usize {
		client.port_scoped.as_ref().expect("port-scoped").cache.lock().expect("cache lock").len()
	}

	#[test]
	fn port_scoped_clients_are_reused_per_port_and_bounded() {
		let client = port_deny_client();
		let url = |port: u16| Url::parse(&format!("http://127.0.0.1:{port}/")).unwrap();
		for _ in 0..3 {
			let _ = client.request(Method::GET, url(8001)).unwrap();
		}
		assert_eq!(cached_clients(&client), 1, "one client is shared by every request to a port");
		let _ = client.request(Method::GET, url(8002)).unwrap();
		assert_eq!(cached_clients(&client), 2);
		for port in 9000..9000 + 2 * PORT_SCOPED_CACHE_CAPACITY as u16 {
			let _ = client.request(Method::GET, url(port)).unwrap();
		}
		assert_eq!(cached_clients(&client), PORT_SCOPED_CACHE_CAPACITY);
	}

	#[tokio::test]
	async fn port_scoped_client_refuses_a_cross_port_redirect() {
		let target = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
		let target_port = target.local_addr().unwrap().port();
		let origin = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
		let origin_port = origin.local_addr().unwrap().port();
		std::thread::spawn(move || {
			if let Ok((mut stream, _)) = origin.accept() {
				let mut buf = [0u8; 1024];
				let _ = stream.read(&mut buf);
				let _ = write!(
					stream,
					"HTTP/1.1 302 Found\r\nLocation: http://127.0.0.1:{target_port}/\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
				);
			}
		});
		let client = port_deny_client();
		let url = Url::parse(&format!("http://127.0.0.1:{origin_port}/")).unwrap();
		let err = client
			.request(Method::GET, url)
			.unwrap()
			.send()
			.await
			.expect_err("a redirect to another port must not be followed");
		assert!(err.is_redirect(), "unexpected error: {err:?}");
		target.set_nonblocking(true).unwrap();
		assert!(target.accept().is_err(), "the redirect target must not be connected to");
	}
}
