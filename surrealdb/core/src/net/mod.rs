//! Shared, capability-aware networking helpers for outbound HTTP requests.
//!
//! Both outbound clients in the engine must enforce SurrealDB's network
//! capabilities — the general-purpose protected HTTP client (`crate::http`,
//! behind the `http` feature) and the JWKS fetch client (`crate::iam::jwks`,
//! behind the `jwks` feature). Enforcing the allow/deny rules on the requested
//! hostname *string* alone is not sufficient: an allow-listed hostname can
//! resolve (or be made to resolve, e.g. via DNS rebinding) to a loopback,
//! link-local, cloud-metadata or otherwise private address. A direct URL to
//! that IP would be denied by capabilities, but a host-string check performed
//! before DNS resolution would let the request through (SSRF).
//!
//! To close that gap, this module provides [`FilteringResolver`], a
//! `reqwest`-compatible DNS resolver that re-checks every resolved IP address
//! against the configured allow/deny rules and blocks private/special-use
//! addresses unless they are explicitly allowed. It lives here, rather than in
//! `crate::http`, so the JWKS path can reuse it without depending on the `http`
//! feature.
//!
//! The entire module is gated to non-WASM targets because it depends on
//! `tokio`'s system DNS resolver; on WASM the outbound clients are built
//! without a custom resolver.

use std::error::Error;
use std::net::IpAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use ipnet::IpNet;
use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use tokio::net::lookup_host;
use url::Host;

use crate::dbs::capabilities::{NetTarget, Target, Targets};

/// Tracks the effective destination port of the current outbound HTTP hop so
/// [`FilteringResolver`] can enforce port-bearing `allow_net` / `deny_net`
/// rules (such as `--deny-net <ip>:443`) against the exact port being
/// connected, even though `reqwest`'s [`Resolve`] trait passes only the bare
/// hostname.
pub(crate) struct ActivePort(AtomicU32);

impl ActivePort {
	const NONE: u32 = u32::MAX;

	pub(crate) fn new(port: Option<u16>) -> Self {
		Self(AtomicU32::new(port.map_or(Self::NONE, u32::from)))
	}

	#[cfg(any(feature = "jwks", test))]
	pub(crate) fn set(&self, port: Option<u16>) {
		self.0.store(port.map_or(Self::NONE, u32::from), Ordering::Release);
	}

	pub(crate) fn get(&self) -> Option<u16> {
		u16::try_from(self.0.load(Ordering::Acquire)).ok()
	}
}

/// Which ports [`NetFilter`] permits on a given hostname before resolved-IP
/// checks run.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum HostGrant {
	/// No port on this host is permitted: either no `allow` rule covers it, or
	/// `deny` covers the whole host (or every port `allow` grants on it).
	Denied,
	/// At least one port-less `allow` rule covers this host and no port-less
	/// `deny` rule covers it, so ports not individually denied remain reachable.
	AnyAllowedPort,
	/// Only these specific ports are granted on this host (and none of them is
	/// denied on the hostname).
	Ports(Vec<u16>),
}

/// The allow/deny network rules applied to outbound requests, shared between an
/// outbound client's redirect policy and its [`FilteringResolver`].
pub(crate) struct NetFilter {
	pub(crate) allow: Targets<NetTarget>,
	pub(crate) deny: Targets<NetTarget>,
}

impl NetFilter {
	/// Returns `true` when `deny` contains at least one port-bearing IP literal
	/// rule (`<ip>:<port>`).
	///
	/// Only `<ip>:<port>` rules in `deny` depend on the destination port at the
	/// resolved-IP layer: hostname+port rules are enforced on the URL host
	/// before resolution (and on every redirect hop), while bare-IP, CIDR, and
	/// special-use IP rules apply across all ports.
	#[cfg(feature = "http")]
	pub(crate) fn has_port_specific_ip_deny(&self) -> bool {
		match &self.deny {
			Targets::Some(rules) => rules.iter().any(|rule| {
				matches!(rule, NetTarget::Host(Host::Ipv4(_) | Host::Ipv6(_), Some(_)))
			}),
			Targets::None | Targets::All => false,
		}
	}

	/// Returns `true` when `deny` contains a port-bearing rule covering
	/// `canonical_ip` on any single port.
	fn has_port_specific_ip_deny_for(&self, canonical_ip: IpAddr) -> bool {
		let ip_host = net_target_host_from_ip(canonical_ip);
		match &self.deny {
			Targets::Some(rules) => rules.iter().any(|rule| match rule {
				NetTarget::Host(_, Some(port)) => {
					rule.matches(&NetTarget::Host(ip_host.clone(), Some(*port)))
				}
				NetTarget::Host(_, None)
				| NetTarget::IPNet(_)
				| NetTarget::Wildcard {
					..
				} => false,
			}),
			Targets::None | Targets::All => false,
		}
	}

	/// Evaluates whether `host` (already canonicalised via
	/// [`NetTarget::canonical_host`]) may be resolved via DNS, and which ports
	/// on it are authorised.
	///
	/// When `requested_port` is `Some(port)` (supplied via [`ActivePort`]),
	/// checks that exact `(host, port)` target and returns
	/// `HostGrant::Ports(vec![port])` if permitted or `HostGrant::Denied`
	/// otherwise.
	///
	/// When `requested_port` is `None` (`reqwest`'s [`Resolve`] trait passes
	/// only the bare hostname when no [`ActivePort`] is attached):
	///
	/// - A port-bearing allow rule (`example.com:443` or `*.example.com:443`) permits resolving the
	///   host for those ports, unless `deny` also covers them.
	/// - A port-bearing deny rule (`example.com:80` or `*.example.com:80`) forbids only that port
	///   and does not block resolving the name when other ports remain allowed; a port-less deny
	///   covering the host blocks resolution outright.
	pub(crate) fn host_grant(&self, host: &Host<String>, requested_port: Option<u16>) -> HostGrant {
		if let Some(port) = requested_port {
			let target = NetTarget::Host(host.clone(), Some(port));
			return if self.allow.matches(&target) && !self.deny.matches(&target) {
				HostGrant::Ports(vec![port])
			} else {
				HostGrant::Denied
			};
		}

		let bare_target = NetTarget::Host(host.clone(), None);
		if self.deny.matches(&bare_target) {
			return HostGrant::Denied;
		}
		match &self.allow {
			Targets::None => HostGrant::Denied,
			Targets::All => HostGrant::AnyAllowedPort,
			Targets::Some(rules) => {
				let mut ports = Vec::new();
				for rule in rules {
					match rule {
						NetTarget::Host(_, None)
						| NetTarget::IPNet(_)
						| NetTarget::Wildcard {
							port: None,
							..
						} => {
							if rule.matches(&bare_target) {
								return HostGrant::AnyAllowedPort;
							}
						}
						NetTarget::Host(_, Some(port))
						| NetTarget::Wildcard {
							port: Some(port),
							..
						} => {
							let port_target = NetTarget::Host(host.clone(), Some(*port));
							if rule.matches(&port_target) && !self.deny.matches(&port_target) {
								ports.push(*port);
							}
						}
					}
				}
				ports.sort_unstable();
				ports.dedup();
				if ports.is_empty() {
					HostGrant::Denied
				} else {
					HostGrant::Ports(ports)
				}
			}
		}
	}

	/// Checks whether a resolved `ip` is permitted for a hostname whose grant is
	/// `grant`. Returns `Err(target)` with the canonical `/32` or `/128`
	/// [`IpNet`] when the address must be blocked.
	pub(crate) fn check_resolved_ip(&self, ip: IpAddr, grant: &HostGrant) -> Result<(), IpNet> {
		let canonical = ip.to_canonical();
		let target = IpNet::from(canonical);
		let ip_target = NetTarget::IPNet(target);
		match grant {
			HostGrant::Denied => return Err(target),
			HostGrant::AnyAllowedPort => {
				// Reachable only when the caller supplied no `requested_port`:
				// fail closed if any port on this IP is denied, since the
				// resolver cannot verify which port will be connected.
				if self.has_port_specific_ip_deny_for(canonical) {
					return Err(target);
				}
			}
			HostGrant::Ports(ports) => {
				let ip_host = net_target_host_from_ip(canonical);
				// When `requested_port` was supplied, `ports` holds that single
				// port so this checks the exact `(ip, requested_port)` pair.
				// When `requested_port` was `None`, `ports` holds every port
				// granted on the hostname and `.any(...)` fails closed if any
				// of those ports is denied on `ip`.
				if ports.is_empty()
					|| ports.iter().any(|port| {
						self.deny.matches(&NetTarget::Host(ip_host.clone(), Some(*port)))
					}) {
					return Err(target);
				}
			}
		}
		if self.deny.matches(&ip_target) {
			return Err(target);
		}
		if !matches!(self.allow, Targets::All)
			&& common::net::is_special_use_ip(ip)
			&& !self.allow.matches(&ip_target)
		{
			// A special-use address that is not explicitly listed in the
			// allow rules is blocked even when the originating hostname
			// was allowed. Skipped when `allow_net = all`.
			//
			// The predicate is shared with the Surrealism DNS shim, which
			// filters what a guest's `wasi:sockets` lookup hands back; the
			// two enforcement points have to answer identically or a module
			// reaches what a query cannot. Its membership is the whole IANA
			// special-purpose registry, which is wider than "private" — the
			// documentation blocks and the multicast ranges are in it too.
			// Deliberately over-broad: refusing an address that is merely
			// unusual costs a connection that almost certainly should not
			// have been made, and admitting one that is not is an SSRF. A
			// deployment that needs one of these names it in `--allow-net`,
			// which is what the clause above checks.
			return Err(target);
		}
		Ok(())
	}
}

/// A `reqwest` DNS resolver that enforces network capabilities at the IP level.
///
/// The hostname is first checked against the allow/deny rules, then resolved,
/// and finally every resolved address is checked again so that an allow-listed
/// hostname cannot be used to reach a private/special-use IP that is not itself
/// explicitly allowed.
pub(crate) struct FilteringResolver {
	pub(crate) filter: Arc<NetFilter>,
	active_port: Option<Arc<ActivePort>>,
}

impl FilteringResolver {
	#[cfg(any(feature = "http", test))]
	pub(crate) fn from_net_filter(filter: Arc<NetFilter>) -> Self {
		FilteringResolver {
			filter,
			active_port: None,
		}
	}

	pub(crate) fn with_active_port(filter: Arc<NetFilter>, active_port: Arc<ActivePort>) -> Self {
		FilteringResolver {
			filter,
			active_port: Some(active_port),
		}
	}
}

impl Resolve for FilteringResolver {
	fn resolve(&self, name: Name) -> Resolving {
		let filter = Arc::clone(&self.filter);
		let requested_port = self.active_port.as_ref().and_then(|p| p.get());
		let name_str = name.as_str().to_string();
		Box::pin(async move {
			// Check the domain name (if any) matches the allowlist. The name is
			// read as a host, never through the rule parser, so a name spelled
			// like a wildcard rule is matched as the one host it is.
			let parsed_host =
				Host::parse(&name_str).map_err(|x| Box::new(x) as Box<dyn Error + Send + Sync>)?;
			let canonical_host = NetTarget::canonical_host(parsed_host);
			let grant = filter.host_grant(&canonical_host, requested_port);
			// If the domain name itself is not allowed, return an error
			if matches!(grant, HostGrant::Denied) {
				let name_target = NetTarget::Host(canonical_host, requested_port);
				return Err(Box::new(crate::dbs::capabilities::Error::NetTargetNotAllowed(
					name_target.to_string(),
				)) as Box<dyn Error + Send + Sync>);
			}
			// Resolve the addresses
			let addrs: Vec<std::net::SocketAddr> = lookup_host((name_str, 0_u16))
				.await
				.map_err(|x| Box::new(x) as Box<dyn Error + Send + Sync>)?
				.collect();
			// Check each resolved address against the deny list and private-IP
			// rules, collecting allowed addresses and tracking the first denied
			// address for error reporting.
			let mut allowed = Vec::new();
			let mut first_denied = None;
			for addr in addrs {
				match filter.check_resolved_ip(addr.ip(), &grant) {
					Ok(()) => allowed.push(addr),
					Err(denied) => {
						if first_denied.is_none() {
							first_denied = Some(denied);
						}
					}
				}
			}
			// If all addresses were denied, return a proper error
			if allowed.is_empty()
				&& let Some(denied) = first_denied
			{
				return Err(Box::new(crate::dbs::capabilities::Error::NetTargetNotAllowed(
					denied.to_string(),
				)) as Box<dyn Error + Send + Sync>);
			}
			Ok(Box::new(allowed.into_iter()) as Addrs)
		}) as Resolving
	}
}

/// Resolves a [`NetTarget`] to the target forms its addresses must be checked
/// against.
///
/// A `Host` target is resolved via DNS (port 80 when none is given) and each
/// resolved address yields **two** targets, so callers can check every address a
/// host actually points at against every rule shape:
///
/// * `NetTarget::IPNet` — matched by bare-IP and CIDR rules.
/// * `NetTarget::Host(<ip>, Some(port))` — matched by port-bearing rules (`--deny-net IP:PORT`),
///   which parse to `NetTarget::Host(_, Some(_))` and structurally never match an `IPNet`. Without
///   this form an `IP:PORT` deny rule matched no resolved address at all, so a request to a
///   hostname that resolves to the denied endpoint escaped it.
///
/// An `IPNet` target needs no resolution and yields an empty vector.
///
/// This resolves the *request* target, so an IP or CIDR deny rule is enforced
/// against every address a hostname points at. It does not resolve the *rule*:
/// a deny rule keyed on a hostname is matched only against the literal request
/// host (in `check_allowed_net`, before this resolution), so a request
/// addressed to the IP that hostname resolves to is not caught.
/// Deny an endpoint by IP/CIDR to block it however it is addressed.
#[cfg(feature = "http")]
pub(crate) async fn resolve_net_target(
	target: &NetTarget,
) -> Result<Vec<NetTarget>, std::io::Error> {
	match target {
		NetTarget::Host(h, p) => {
			let port = p.unwrap_or(80);
			let mut out = Vec::new();
			for a in tokio::net::lookup_host((h.to_string(), port)).await? {
				let ip = a.ip().to_canonical();
				out.push(NetTarget::IPNet(ip.into()));
				out.push(NetTarget::Host(net_target_host_from_ip(ip), Some(port)));
			}
			Ok(out)
		}
		NetTarget::IPNet(_) => Ok(vec![]),
		// A wildcard is only ever a rule; a request target is built from one
		// URL host, so there is nothing to resolve.
		NetTarget::Wildcard {
			..
		} => Ok(vec![]),
	}
}

/// Renders an [`IpAddr`] as the [`Host`] form a [`NetTarget::Host`] carries,
/// so a resolved address can be compared against a port-bearing rule whose own
/// host was written as an IP literal.
fn net_target_host_from_ip(ip: IpAddr) -> Host<String> {
	// `to_canonical` unwraps `::ffff:a.b.c.d` so a rule written as the IPv4
	// literal still matches an address delivered in IPv4-mapped form.
	match ip.to_canonical() {
		IpAddr::V4(v4) => Host::Ipv4(v4),
		IpAddr::V6(v6) => Host::Ipv6(v6),
	}
}

#[cfg(test)]
mod tests {
	use std::net::IpAddr;
	use std::str::FromStr;
	use std::sync::Arc;

	use reqwest::dns::{Name, Resolve};
	use url::Host;

	use super::{ActivePort, FilteringResolver, HostGrant, NetFilter};
	#[cfg(feature = "http")]
	use crate::dbs::capabilities::Target;
	use crate::dbs::capabilities::{Capabilities, NetTarget, Targets};

	/// Helper: create a `FilteringResolver` with the given allow/deny configuration.
	fn make_resolver(allow: Targets<NetTarget>, deny: Targets<NetTarget>) -> FilteringResolver {
		FilteringResolver::from_net_filter(Arc::new(NetFilter {
			allow,
			deny,
		}))
	}

	fn parse_targets(entries: &[&str]) -> Targets<NetTarget> {
		Targets::Some(
			entries
				.iter()
				.map(|entry| NetTarget::from_str(entry).expect("valid NetTarget"))
				.collect(),
		)
	}

	fn canonical_host(s: &str) -> Host<String> {
		NetTarget::canonical_host(Host::parse(s).expect("valid host"))
	}

	/// Verifies that resolved private/loopback IPs are blocked when they are not
	/// explicitly listed in `allow_net`, even if the originating hostname is.
	#[tokio::test]
	async fn test_filtering_resolver_private_ip_via_hostname_blocked() {
		// Allow only the *hostname* "localhost" — NOT the loopback IPs it resolves to.
		let resolver = make_resolver(parse_targets(&["localhost"]), Targets::None);
		let name = Name::from_str("localhost").expect("valid DNS name");
		let result = resolver.resolve(name).await;

		// "localhost" resolves to loopback (127.0.0.1 and/or ::1), both of
		// which are private and not explicitly listed in allow_net as IPs.
		// All resolved addresses must therefore be blocked.
		match result {
			Ok(_) => panic!(
				"Expected FilteringResolver to block private IP resolved from an allowed hostname"
			),
			Err(e) => assert!(
				e.to_string().contains("Access to network target"),
				"Expected a NetTargetNotAllowed error, got: {e}"
			),
		}
	}

	/// Verifies that resolution succeeds when `allow_net = all`, where private
	/// IP filtering is intentionally skipped.
	#[tokio::test]
	async fn test_filtering_resolver_private_ip_allowed_when_allow_all() {
		let resolver = make_resolver(Targets::All, Targets::None);
		let name = Name::from_str("localhost").expect("valid DNS name");
		let result = resolver.resolve(name).await;
		assert!(result.is_ok(), "Expected resolution to succeed with allow_net = all");
	}

	/// `--allow-net example.com:443` (and wildcard
	/// `*.example.com:443`) must permit DNS resolution of that host and permit
	/// port 443 while still rejecting port 80 and other ports/hosts.
	#[tokio::test]
	async fn test_host_port_allow_permits_resolution_and_restricts_ports() {
		let allow = parse_targets(&["example.com:443"]);
		let filter = NetFilter {
			allow: allow.clone(),
			deny: Targets::None,
		};
		let caps = Capabilities::default().with_network_targets(allow);

		assert_eq!(
			filter.host_grant(&canonical_host("example.com"), None),
			HostGrant::Ports(vec![443])
		);
		assert_eq!(
			filter.host_grant(&canonical_host("EXAMPLE.COM."), None),
			HostGrant::Ports(vec![443])
		);
		assert_eq!(
			filter.host_grant(&canonical_host("example.com"), Some(443)),
			HostGrant::Ports(vec![443])
		);
		assert_eq!(filter.host_grant(&canonical_host("example.com"), Some(80)), HostGrant::Denied);
		assert_eq!(
			filter.host_grant(&canonical_host("other.example.com"), None),
			HostGrant::Denied
		);

		assert!(
			caps.allows_network_target(&NetTarget::from_str("example.com:443").expect("target"))
		);
		assert!(
			!caps.allows_network_target(&NetTarget::from_str("example.com:80").expect("target"))
		);
		assert!(
			!caps.allows_network_target(&NetTarget::from_str("example.com:8443").expect("target"))
		);

		// Port-bearing wildcard rules must likewise allow resolving subdomains.
		let wildcard_allow = parse_targets(&["*.example.com:443"]);
		let wildcard_filter = NetFilter {
			allow: wildcard_allow.clone(),
			deny: Targets::None,
		};
		let wildcard_caps = Capabilities::default().with_network_targets(wildcard_allow);
		assert_eq!(
			wildcard_filter.host_grant(&canonical_host("api.example.com"), None),
			HostGrant::Ports(vec![443])
		);
		assert_eq!(
			wildcard_filter.host_grant(&canonical_host("example.com"), None),
			HostGrant::Denied
		);
		assert!(
			wildcard_caps.allows_network_target(
				&NetTarget::from_str("api.example.com:443").expect("target")
			)
		);
		assert!(
			!wildcard_caps
				.allows_network_target(&NetTarget::from_str("api.example.com:80").expect("target"))
		);

		// Live `FilteringResolver::resolve` check against `localhost:443` (with
		// loopback IPs allowed so the special-use IP check passes).
		let resolver =
			make_resolver(parse_targets(&["localhost:443", "127.0.0.1", "::1"]), Targets::None);
		let mut addrs = resolver
			.resolve(Name::from_str("localhost").expect("valid DNS name"))
			.await
			.expect("localhost:443 should permit DNS resolution of localhost");
		assert!(addrs.next().is_some(), "expected at least one resolved address for localhost");

		// Unallowed hostnames are still rejected before lookup.
		let unallowed =
			resolver.resolve(Name::from_str("other.example.com").expect("valid DNS name")).await;
		match unallowed {
			Ok(_) => panic!("Expected unallowed hostname to be rejected"),
			Err(e) => assert!(
				e.to_string().contains("Access to network target 'other.example.com'"),
				"unexpected error: {e}"
			),
		}
	}

	/// Verifies how port-specific and port-less `deny_net` rules interact with
	/// `host:port` `allow_net` rules during DNS resolution and capability checks.
	#[tokio::test]
	async fn test_host_port_allow_and_deny_interactions() {
		// `--allow-net example.com:443 --deny-net example.com:80`:
		// port 443 remains permitted and resolvable; port 80 is rejected.
		let allow = parse_targets(&["example.com:443"]);
		let deny_80 = parse_targets(&["example.com:80"]);
		let filter = NetFilter {
			allow: allow.clone(),
			deny: deny_80.clone(),
		};
		let caps = Capabilities::default()
			.with_network_targets(allow.clone())
			.without_network_targets(deny_80);
		assert_eq!(
			filter.host_grant(&canonical_host("example.com"), None),
			HostGrant::Ports(vec![443])
		);
		assert!(
			caps.allows_network_target(&NetTarget::from_str("example.com:443").expect("target"))
		);
		assert!(
			!caps.allows_network_target(&NetTarget::from_str("example.com:80").expect("target"))
		);

		// `--allow-net example.com --deny-net example.com:80`:
		// port-specific deny does not block DNS resolution for other ports.
		let bare_allow_filter = NetFilter {
			allow: parse_targets(&["example.com"]),
			deny: parse_targets(&["example.com:80"]),
		};
		assert_eq!(
			bare_allow_filter.host_grant(&canonical_host("example.com"), None),
			HostGrant::AnyAllowedPort
		);
		assert_eq!(
			bare_allow_filter.host_grant(&canonical_host("example.com"), Some(443)),
			HostGrant::Ports(vec![443])
		);
		assert_eq!(
			bare_allow_filter.host_grant(&canonical_host("example.com"), Some(80)),
			HostGrant::Denied
		);

		// `--allow-net example.com:443 --deny-net example.com`:
		// unported host deny blocks DNS resolution altogether.
		let resolver_host_denied = make_resolver(allow.clone(), parse_targets(&["example.com"]));
		let res = resolver_host_denied
			.resolve(Name::from_str("example.com").expect("valid DNS name"))
			.await;
		match res {
			Ok(_) => panic!("Expected --deny-net example.com to block DNS resolution"),
			Err(e) => assert!(
				e.to_string().contains("Access to network target 'example.com'"),
				"unexpected error: {e}"
			),
		}

		// `--allow-net example.com:443 --deny-net example.com:443`:
		// denying every port that `allow` grants on the host also blocks DNS resolution.
		let resolver_port_denied = make_resolver(allow, parse_targets(&["example.com:443"]));
		let res = resolver_port_denied
			.resolve(Name::from_str("example.com").expect("valid DNS name"))
			.await;
		assert!(res.is_err(), "Expected denying the sole allowed port to block DNS resolution");

		// Live `FilteringResolver::resolve` with `localhost`:
		// port-specific deny `:80` lets `localhost:443` resolve; unported `localhost` deny blocks
		// it.
		let localhost_allow = parse_targets(&["localhost:443", "127.0.0.1", "::1"]);
		let allowed_resolver =
			make_resolver(localhost_allow.clone(), parse_targets(&["localhost:80"]));
		assert!(
			allowed_resolver
				.resolve(Name::from_str("localhost").expect("valid DNS name"))
				.await
				.is_ok(),
			"port-specific deny on :80 must not block resolving localhost for :443"
		);

		let denied_resolver = make_resolver(localhost_allow, parse_targets(&["localhost"]));
		assert!(
			denied_resolver
				.resolve(Name::from_str("localhost").expect("valid DNS name"))
				.await
				.is_err(),
			"unported deny on localhost must block DNS resolution"
		);
	}

	/// Verifies that resolved IP addresses (special-use/private IPs, bare/CIDR IP
	/// denies, and port-bearing IP denies) are still enforced when a hostname is
	/// authorised via `host:port`.
	#[tokio::test]
	async fn test_host_port_resolved_ip_checks() {
		// 1. Special-use/loopback IPs resolved via `localhost:443` remain blocked when loopback IPs
		//    are not in `allow_net`.
		let resolver_no_ip = make_resolver(parse_targets(&["localhost:443"]), Targets::None);
		match resolver_no_ip.resolve(Name::from_str("localhost").expect("valid DNS name")).await {
			Ok(_) => panic!("Expected private IP resolved via localhost:443 to be blocked"),
			Err(e) => {
				assert!(e.to_string().contains("Access to network target"), "unexpected error: {e}")
			}
		}

		// 2. A port-pinned special-use IP allow rule on a different port (`127.0.0.1:8080`) must
		//    NOT admit loopback addresses in the DNS resolver (which has no destination port),
		//    preserving SSRF isolation.
		let resolver_other_ip_port = make_resolver(
			parse_targets(&["localhost:443", "127.0.0.1:8080", "[::1]:8080"]),
			Targets::None,
		);
		assert!(
			resolver_other_ip_port
				.resolve(Name::from_str("localhost").expect("valid DNS name"))
				.await
				.is_err(),
			"port-pinned loopback rule must not unlock loopback resolution for other host rules"
		);

		// 3. Public IP, private/metadata IP, CIDR deny, and IP:port deny checks on
		//    `NetFilter::check_resolved_ip`.
		let public_ip = IpAddr::from_str("93.184.216.34").expect("ip");
		let metadata_ip = IpAddr::from_str("169.254.169.254").expect("ip");
		let private_ip = IpAddr::from_str("10.0.0.1").expect("ip");

		let base_filter = NetFilter {
			allow: parse_targets(&["example.com:443"]),
			deny: Targets::None,
		};
		let grant = base_filter.host_grant(&canonical_host("example.com"), None);
		assert_eq!(grant, HostGrant::Ports(vec![443]));
		assert!(base_filter.check_resolved_ip(public_ip, &grant).is_ok());
		assert!(base_filter.check_resolved_ip(metadata_ip, &grant).is_err());
		assert!(base_filter.check_resolved_ip(private_ip, &grant).is_err());

		// Bare IP and CIDR denies block the resolved public IP.
		for deny_rule in ["93.184.216.34", "93.184.216.0/24", "93.184.216.34:443"] {
			let f = NetFilter {
				allow: parse_targets(&["example.com:443"]),
				deny: parse_targets(&[deny_rule]),
			};
			assert!(
				f.check_resolved_ip(public_ip, &grant).is_err(),
				"deny rule {deny_rule} must block resolved IP {public_ip}"
			);
		}

		// A port-bearing IP deny on a *different* port (`:80`) does not block `:443`.
		let different_port_deny = NetFilter {
			allow: parse_targets(&["example.com:443"]),
			deny: parse_targets(&["93.184.216.34:80"]),
		};
		assert!(different_port_deny.check_resolved_ip(public_ip, &grant).is_ok());

		// 4. Live `FilteringResolver::resolve` check with port-bearing IP deny rules.
		let localhost_allow = parse_targets(&["localhost:443", "127.0.0.1", "::1"]);
		let denied_443 =
			make_resolver(localhost_allow.clone(), parse_targets(&["127.0.0.1:443", "[::1]:443"]));
		assert!(
			denied_443.resolve(Name::from_str("localhost").expect("valid DNS name")).await.is_err(),
			"IP:443 deny rules must block localhost when only port 443 is granted"
		);

		let denied_80 =
			make_resolver(localhost_allow, parse_targets(&["127.0.0.1:80", "[::1]:80"]));
		assert!(
			denied_80.resolve(Name::from_str("localhost").expect("valid DNS name")).await.is_ok(),
			"IP:80 deny rules must not block localhost when port 443 is granted"
		);
	}

	/// Regression test: when a hostname is allowed on multiple ports (or all
	/// ports) and `deny_net` blocks a resolved `IP:port` on only one of those
	/// ports (e.g. `allow_net = ["example.com:443", "example.com:8443"]` with
	/// `deny_net = ["93.184.216.34:443"]`), the resolver must enforce the exact
	/// requested port — blocking `:443`, permitting `:8443`, and failing closed
	/// when no `ActivePort` is supplied.
	#[tokio::test]
	async fn test_multi_port_host_allow_with_ip_port_deny() {
		let public_ip = IpAddr::from_str("93.184.216.34").expect("ip");
		let host = canonical_host("example.com");

		// 1. Multi-port host allow: `example.com:443` + `example.com:8443`, with
		//    `93.184.216.34:443` denied.
		let multi_port_filter = NetFilter {
			allow: parse_targets(&["example.com:443", "example.com:8443"]),
			deny: parse_targets(&["93.184.216.34:443"]),
		};
		let grant_443 = multi_port_filter.host_grant(&host, Some(443));
		assert_eq!(grant_443, HostGrant::Ports(vec![443]));
		assert!(
			multi_port_filter.check_resolved_ip(public_ip, &grant_443).is_err(),
			"93.184.216.34:443 must be blocked when requested_port is 443"
		);

		let grant_8443 = multi_port_filter.host_grant(&host, Some(8443));
		assert_eq!(grant_8443, HostGrant::Ports(vec![8443]));
		assert!(
			multi_port_filter.check_resolved_ip(public_ip, &grant_8443).is_ok(),
			"93.184.216.34:8443 must remain allowed when only :443 is denied"
		);

		let grant_no_port = multi_port_filter.host_grant(&host, None);
		assert_eq!(grant_no_port, HostGrant::Ports(vec![443, 8443]));
		assert!(
			multi_port_filter.check_resolved_ip(public_ip, &grant_no_port).is_err(),
			"without requested_port, multi-port grant must fail closed when any granted port is denied on the IP"
		);

		// 2. Port-less host allow (`example.com`) with `93.184.216.34:443` denied: blocks `:443`,
		//    permits `:8443`, and fails closed when port is unknown.
		let bare_host_filter = NetFilter {
			allow: parse_targets(&["example.com"]),
			deny: parse_targets(&["93.184.216.34:443"]),
		};
		let bare_grant_443 = bare_host_filter.host_grant(&host, Some(443));
		assert!(bare_host_filter.check_resolved_ip(public_ip, &bare_grant_443).is_err());

		let bare_grant_8443 = bare_host_filter.host_grant(&host, Some(8443));
		assert!(bare_host_filter.check_resolved_ip(public_ip, &bare_grant_8443).is_ok());

		let bare_grant_no_port = bare_host_filter.host_grant(&host, None);
		assert_eq!(bare_grant_no_port, HostGrant::AnyAllowedPort);
		assert!(
			bare_host_filter.check_resolved_ip(public_ip, &bare_grant_no_port).is_err(),
			"AnyAllowedPort without requested_port must fail closed when an IP:port deny covers the IP"
		);

		// 3. Live `FilteringResolver::resolve` check with `ActivePort` on `localhost`.
		let live_filter = Arc::new(NetFilter {
			allow: parse_targets(&["localhost:443", "localhost:8443", "127.0.0.1", "::1"]),
			deny: parse_targets(&["127.0.0.1:443", "[::1]:443"]),
		});
		let active_port = Arc::new(ActivePort::new(Some(443)));
		let resolver =
			FilteringResolver::with_active_port(Arc::clone(&live_filter), Arc::clone(&active_port));

		assert!(
			resolver.resolve(Name::from_str("localhost").expect("valid DNS name")).await.is_err(),
			"FilteringResolver with ActivePort(443) must block localhost resolving to denied IP:443"
		);

		active_port.set(Some(8443));
		assert!(
			resolver.resolve(Name::from_str("localhost").expect("valid DNS name")).await.is_ok(),
			"FilteringResolver with ActivePort(8443) must allow localhost on non-denied port 8443"
		);

		active_port.set(None);
		assert!(
			resolver.resolve(Name::from_str("localhost").expect("valid DNS name")).await.is_err(),
			"FilteringResolver with ActivePort(None) must fail closed"
		);
	}

	/// End-to-end regression test on `HttpClient` / `http::get`: when a hostname
	/// is allowed on two ports (`localhost:<denied_port>` and
	/// `localhost:<allowed_port>`) and `deny_net` blocks the resolved loopback
	/// `IP:<denied_port>`, direct requests to `<allowed_port>` succeed while
	/// both direct requests AND 302 redirects from `<allowed_port>` to
	/// `localhost:<denied_port>` are blocked before contacting `<denied_port>`.
	#[tokio::test]
	#[cfg(all(feature = "http", feature = "kv-mem"))]
	async fn test_http_redirect_enforces_ip_port_deny_on_multi_port_host() {
		use wiremock::matchers::{method, path};
		use wiremock::{Mock, MockServer, ResponseTemplate};

		use crate::dbs::Session;
		use crate::kvs::Datastore;

		let denied_server = MockServer::start().await;
		Mock::given(method("GET"))
			.and(path("/secret"))
			.respond_with(ResponseTemplate::new(200).set_body_string("secret"))
			.expect(0)
			.mount(&denied_server)
			.await;
		let denied_port = denied_server.address().port();

		let allowed_server = MockServer::start().await;
		Mock::given(method("GET"))
			.and(path("/ok"))
			.respond_with(ResponseTemplate::new(200).set_body_string("ok"))
			.expect(1)
			.mount(&allowed_server)
			.await;
		Mock::given(method("GET"))
			.and(path("/redirect-to-denied-ip-port"))
			.respond_with(
				ResponseTemplate::new(302)
					.insert_header("location", format!("http://localhost:{denied_port}/secret")),
			)
			.expect(1)
			.mount(&allowed_server)
			.await;
		let allowed_port = allowed_server.address().port();

		let allow_denied_host = format!("localhost:{denied_port}");
		let allow_allowed_host = format!("localhost:{allowed_port}");
		let deny_v4 = format!("127.0.0.1:{denied_port}");
		let deny_v6 = format!("[::1]:{denied_port}");
		let caps = Capabilities::all()
			.with_network_targets(parse_targets(&[
				&allow_denied_host,
				&allow_allowed_host,
				"127.0.0.1",
				"::1",
			]))
			.without_network_targets(parse_targets(&[&deny_v4, &deny_v6]));

		let ds = Datastore::builder()
			.with_capabilities(caps)
			.build_with_path("memory")
			.await
			.expect("datastore");
		ds.execute("DEFINE NS test; DEFINE DB test;", &Session::owner(), None)
			.await
			.expect("setup ns/db");
		let session = Session::owner().with_ns("test").with_db("test");

		// 1. Direct request to the non-denied port succeeds.
		let mut ok_res = ds
			.execute(
				&format!("RETURN http::get('http://localhost:{allowed_port}/ok')"),
				&session,
				None,
			)
			.await
			.expect("execute allowed http::get");
		let val = ok_res.remove(0).result.expect("http::get to allowed port must succeed");
		assert_eq!(val, crate::types::PublicValue::String("ok".to_string()));

		// 2. Direct request to the IP:port-denied endpoint via `localhost` fails.
		let mut direct_denied = ds
			.execute(
				&format!("RETURN http::get('http://localhost:{denied_port}/secret')"),
				&session,
				None,
			)
			.await
			.expect("execute denied http::get");
		assert!(
			direct_denied.remove(0).result.is_err(),
			"direct http::get to localhost:{denied_port} must be blocked by IP:port deny"
		);

		// 3. Redirect from `localhost:<allowed_port>` to `localhost:<denied_port>` passes the
		//    hostname redirect check (since `localhost:<denied_port>` is in `allow_net`) and must
		//    be blocked by `FilteringResolver` on the redirect hop's port before connecting.
		let mut redirect_denied = ds
			.execute(
				&format!(
					"RETURN http::get('http://localhost:{allowed_port}/redirect-to-denied-ip-port')"
				),
				&session,
				None,
			)
			.await
			.expect("execute redirect http::get");
		assert!(
			redirect_denied.remove(0).result.is_err(),
			"redirect to localhost:{denied_port} must be blocked by IP:port deny"
		);

		allowed_server.verify().await;
		denied_server.verify().await;
	}

	/// End-to-end test through `http::get`, `Context::check_allowed_net`,
	/// redirect validation, and `FilteringResolver`: `--allow-net localhost:<p1>`
	/// allows requests to `localhost:<p1>` while blocking direct requests and
	/// redirects to `localhost:<p2>`.
	#[tokio::test]
	#[cfg(all(feature = "http", feature = "kv-mem"))]
	async fn test_http_get_end_to_end_with_host_port_allow() {
		use wiremock::matchers::{method, path};
		use wiremock::{Mock, MockServer, ResponseTemplate};

		use crate::dbs::Session;
		use crate::kvs::Datastore;

		let other_server = MockServer::start().await;
		Mock::given(method("GET"))
			.and(path("/json"))
			.respond_with(ResponseTemplate::new(200).set_body_string("secret"))
			.expect(0)
			.mount(&other_server)
			.await;
		let other_port = other_server.address().port();

		let allowed_server = MockServer::start().await;
		Mock::given(method("GET"))
			.and(path("/json"))
			.respond_with(ResponseTemplate::new(200).set_body_string("ok"))
			.expect(1)
			.mount(&allowed_server)
			.await;
		Mock::given(method("GET"))
			.and(path("/redirect-other-port"))
			.respond_with(
				ResponseTemplate::new(302)
					.insert_header("location", format!("http://localhost:{other_port}/json")),
			)
			.expect(1)
			.mount(&allowed_server)
			.await;
		let allowed_port = allowed_server.address().port();

		// Allow `localhost:<allowed_port>` (plus loopback IPs for special-use IP
		// validation) and deny `localhost:80`: `allowed_port` must resolve and
		// succeed, while `other_port` (not in `allow_net`) and implicit `:80` (in
		// `deny_net` and not in `allow_net`) must both be rejected.
		let allow_entry = format!("localhost:{allowed_port}");
		let caps = Capabilities::all()
			.with_network_targets(parse_targets(&[&allow_entry, "127.0.0.1", "::1"]))
			.without_network_targets(parse_targets(&["localhost:80"]));

		let ds = Datastore::builder()
			.with_capabilities(caps)
			.build_with_path("memory")
			.await
			.expect("datastore");
		ds.execute("DEFINE NS test; DEFINE DB test;", &Session::owner(), None)
			.await
			.expect("setup ns/db");
		let session = Session::owner().with_ns("test").with_db("test");

		// 1. Request to the allowed `host:port` succeeds end-to-end.
		let mut ok_res = ds
			.execute(
				&format!("RETURN http::get('http://localhost:{allowed_port}/json')"),
				&session,
				None,
			)
			.await
			.expect("execute allowed http::get");
		let val = ok_res.remove(0).result.expect("http::get to allowed host:port must succeed");
		assert_eq!(val, crate::types::PublicValue::String("ok".to_string()));

		// 2. Direct request to another port on the same host (not in `allow_net`) is rejected.
		let mut blocked_res = ds
			.execute(
				&format!("RETURN http::get('http://localhost:{other_port}/json')"),
				&session,
				None,
			)
			.await
			.expect("execute disallowed port http::get");
		let err = blocked_res
			.remove(0)
			.result
			.expect_err("http::get to disallowed port must fail")
			.to_string();
		assert_eq!(
			err,
			format!("Access to network target 'localhost:{other_port}' is not allowed")
		);

		// 3. Direct request to implicit port 80 is also rejected.
		let mut port_80_res = ds
			.execute("RETURN http::get('http://localhost/json')", &session, None)
			.await
			.expect("execute port 80 http::get");
		let port_80_err =
			port_80_res.remove(0).result.expect_err("http::get to port 80 must fail").to_string();
		assert_eq!(port_80_err, "Access to network target 'localhost:80' is not allowed");

		// 4. Redirect from the allowed port to another port on the same host is rejected by the
		//    redirect policy before connecting.
		let mut redirect_res = ds
			.execute(
				&format!("RETURN http::get('http://localhost:{allowed_port}/redirect-other-port')"),
				&session,
				None,
			)
			.await
			.expect("execute redirect http::get");
		let redirect_err = redirect_res
			.remove(0)
			.result
			.expect_err("redirect to disallowed port must fail")
			.to_string();
		assert!(
			redirect_err.contains("error following redirect"),
			"expected redirect policy rejection, got: {redirect_err}"
		);

		allowed_server.verify().await;
		other_server.verify().await;
	}

	// An `IP:PORT` deny rule parses to `NetTarget::Host(_, Some(_))`, which
	// structurally never matches a `NetTarget::IPNet`, so before the port-bearing
	// `Host` form was emitted it matched no resolved address and a request to a
	// hostname resolving to the denied endpoint escaped it. `resolve_net_target`
	// now emits each resolved address in port-bearing `Host` form so the rule is
	// enforced against every address the hostname points at.
	#[tokio::test]
	#[cfg(feature = "http")]
	async fn test_net_target_resolve_emits_port_bearing_form() {
		// `localhost:9999` resolves to the same endpoint an `IP:9999` rule names.
		let via_name =
			super::resolve_net_target(&NetTarget::from_str("localhost:9999").expect("target"))
				.await
				.expect("resolve localhost:9999");
		// System configuration decides whether localhost resolves to v4, v6 or
		// both; requiring one loopback form keeps the test portable.
		let ipv4_rule = NetTarget::from_str("127.0.0.1:9999").expect("target");
		let ipv6_rule = NetTarget::from_str("[::1]:9999").expect("target");
		assert!(
			via_name.iter().any(|t| ipv4_rule.matches(t))
				|| via_name.iter().any(|t| ipv6_rule.matches(t)),
			"a port-bearing IP rule must match a hostname that resolves to it, got: {via_name:?}"
		);
		// An IP-literal target resolves to the same two forms, so a port-bearing
		// IP rule matches the resolved form of its own literal.
		let via_ip =
			super::resolve_net_target(&NetTarget::from_str("127.0.0.1:9999").expect("target"))
				.await
				.expect("resolve 127.0.0.1:9999");
		assert!(
			via_ip.iter().any(|t| ipv4_rule.matches(t)),
			"a port-bearing rule must match the resolved form of its own IP literal, got: {via_ip:?}"
		);
		// The boundary, asserted so it stays deliberate: only the *request*
		// target is resolved, never the *rule*. A hostname deny rule is matched
		// against the literal request host in `check_allowed_net`, so it does not
		// match the resolved (IP-form) targets here — a request addressed to the
		// IP a denied hostname resolves to is not caught. Block endpoints by
		// IP/CIDR, not by hostname.
		let hostname_rule = NetTarget::from_str("example.com:9999").expect("target");
		assert!(
			!via_ip.iter().any(|t| hostname_rule.matches(t)),
			"a hostname rule matches only the literal request host, not resolved IPs: {via_ip:?}"
		);
		// Negative control: the rule must stay port-specific. A different port
		// on the same host is not covered.
		let other_port = NetTarget::from_str("127.0.0.1:1234").expect("target");
		assert!(
			!via_ip.iter().any(|t| other_port.matches(t)),
			"a port-bearing rule must not match a different port, got: {via_ip:?}"
		);
		// Bare-IP and CIDR rules keep matching: the `IPNet` form is still emitted.
		let bare = NetTarget::from_str("127.0.0.1").expect("target");
		assert!(
			via_ip.iter().any(|t| bare.matches(t)),
			"a bare-IP rule must still match, got: {via_ip:?}"
		);
	}

	#[tokio::test]
	#[cfg(feature = "http")]
	async fn test_net_target_resolve_async() {
		// This test is dependent on system configuration.
		// Some systems don't configure localhost to have an ipv6 address, and some
		// don't resolve it to ipv4 either. We only require at least one loopback
		// address to be present.
		let r = super::resolve_net_target(&NetTarget::from_str("localhost").expect("target"))
			.await
			.expect("resolve localhost");
		let has_ipv4 = r.contains(&NetTarget::from_str("127.0.0.1").expect("target"));
		let has_ipv6 = r.contains(&NetTarget::from_str("::1/128").expect("target"));
		assert!(
			has_ipv4 || has_ipv6,
			"Expected localhost to resolve to at least 127.0.0.1 or ::1, got: {:?}",
			r
		);
	}
}
