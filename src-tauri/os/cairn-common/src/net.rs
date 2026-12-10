//! Which network destinations count as public.
//!
//! A rendered web fetch runs a page's own JavaScript on the operator's
//! machine with no person watching, so it may only reach the public internet:
//! never loopback (the Cairn runner listens there), a private or link-local
//! range (cloud metadata lives at 169.254.169.254), or a name that only
//! resolves on the local network. The orchestrator checks a target, and every
//! address it resolves to, before asking for a render; the desktop checks each
//! navigation the page makes. Both ask this one predicate.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use url::Host;

/// Name suffixes that only ever resolve on a local network.
const LOCAL_SUFFIXES: [&str; 5] = [".localhost", ".local", ".lan", ".internal", ".home.arpa"];

/// Whether `host` is a public internet destination: a public address, or a
/// multi-label name outside the local-only suffixes. An IPv6 address that
/// embeds an IPv4 one (mapped, compatible, NAT64, 6to4) is judged by the
/// address it embeds.
pub fn is_public_host<S: AsRef<str>>(host: &Host<S>) -> bool {
    match host {
        Host::Ipv4(ip) => is_public_ipv4(*ip),
        Host::Ipv6(ip) => is_public_ipv6(*ip),
        Host::Domain(name) => is_public_name(name.as_ref()),
    }
}

/// [`is_public_host`] for a resolved address.
pub fn is_public_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => is_public_ipv4(ip),
        IpAddr::V6(ip) => is_public_ipv6(ip),
    }
}

fn is_public_name(name: &str) -> bool {
    let name = name.trim_end_matches('.').to_ascii_lowercase();
    // A single label resolves through the local search domain, if at all.
    if name.is_empty() || !name.contains('.') {
        return false;
    }
    // A name that is really an address literal is judged as one.
    if let Ok(ip) = name.parse::<IpAddr>() {
        return is_public_ip(ip);
    }
    !LOCAL_SUFFIXES.iter().any(|suffix| name.ends_with(suffix))
}

fn is_public_ipv4(ip: Ipv4Addr) -> bool {
    let [a, b, c, _] = ip.octets();
    !(a == 0 // "this network", 0.0.0.0/8
        || a == 10
        || a == 127
        || (a == 100 && (b & 0xc0) == 64) // CGNAT, 100.64.0.0/10
        || (a == 169 && b == 254) // link-local and cloud metadata
        || (a == 172 && (b & 0xf0) == 16)
        || (a == 192 && b == 0 && c == 0) // IETF protocol assignments
        || (a == 192 && b == 0 && c == 2) // documentation
        || (a == 192 && b == 168)
        || (a == 198 && (b & 0xfe) == 18) // benchmarking, 198.18.0.0/15
        || (a == 198 && b == 51 && c == 100) // documentation
        || (a == 203 && b == 0 && c == 113) // documentation
        || a >= 224) // multicast, reserved and broadcast
}

fn is_public_ipv6(ip: Ipv6Addr) -> bool {
    let segments = ip.segments();
    let octets = ip.octets();
    let embedded =
        |at: usize| Ipv4Addr::new(octets[at], octets[at + 1], octets[at + 2], octets[at + 3]);
    // ::ffff:a.b.c.d (mapped) and ::a.b.c.d (compatible), including :: and ::1.
    if segments[..5].iter().all(|s| *s == 0) && (segments[5] == 0 || segments[5] == 0xffff) {
        return is_public_ipv4(embedded(12));
    }
    // NAT64, 64:ff9b::/96.
    if segments[..6] == [0x64, 0xff9b, 0, 0, 0, 0] {
        return is_public_ipv4(embedded(12));
    }
    // 6to4, 2002::/16.
    if segments[0] == 0x2002 {
        return is_public_ipv4(embedded(2));
    }
    let first = segments[0];
    !((first & 0xfe00) == 0xfc00 // unique local, fc00::/7
        || (first & 0xffc0) == 0xfe80 // link local, fe80::/10
        || (first & 0xff00) == 0xff00 // multicast
        || (first == 0x2001 && segments[1] == 0x0db8)) // documentation
}
