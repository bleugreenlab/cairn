use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use url::Host;

const LOCAL_SUFFIXES: [&str; 5] = [".localhost", ".local", ".lan", ".internal", ".home.arpa"];

pub fn is_public_host<S: AsRef<str>>(host: &Host<S>) -> bool {
    match host {
        Host::Ipv4(ip) => is_public_ipv4(*ip),
        Host::Ipv6(ip) => is_public_ipv6(*ip),
        Host::Domain(name) => is_public_name(name.as_ref()),
    }
}

pub fn is_public_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => is_public_ipv4(ip),
        IpAddr::V6(ip) => is_public_ipv6(ip),
    }
}

fn is_public_name(name: &str) -> bool {
    let name = name.trim_end_matches('.').to_ascii_lowercase();
    // WHY: a single label resolves through the local search domain, if at all.
    if name.is_empty() || !name.contains('.') {
        return false;
    }
    if let Ok(ip) = name.parse::<IpAddr>() {
        return is_public_ip(ip);
    }
    !LOCAL_SUFFIXES.iter().any(|suffix| name.ends_with(suffix))
}

fn is_public_ipv4(ip: Ipv4Addr) -> bool {
    let [a, b, c, _] = ip.octets();
    !(a == 0
        || a == 10
        || a == 127
        || (a == 100 && (b & 0xc0) == 64)
        || (a == 169 && b == 254)
        || (a == 172 && (b & 0xf0) == 16)
        || (a == 192 && b == 0 && c == 0)
        || (a == 192 && b == 0 && c == 2)
        || (a == 192 && b == 168)
        || (a == 198 && (b & 0xfe) == 18)
        || (a == 198 && b == 51 && c == 100)
        || (a == 203 && b == 0 && c == 113)
        || a >= 224)
}

fn is_public_ipv6(ip: Ipv6Addr) -> bool {
    let segments = ip.segments();
    let octets = ip.octets();
    let embedded =
        |at: usize| Ipv4Addr::new(octets[at], octets[at + 1], octets[at + 2], octets[at + 3]);
    if segments[..5].iter().all(|s| *s == 0) && (segments[5] == 0 || segments[5] == 0xffff) {
        return is_public_ipv4(embedded(12));
    }
    if segments[..6] == [0x64, 0xff9b, 0, 0, 0, 0] {
        return is_public_ipv4(embedded(12));
    }
    if segments[0] == 0x2002 {
        return is_public_ipv4(embedded(2));
    }
    let first = segments[0];
    !((first & 0xfe00) == 0xfc00
        || (first & 0xffc0) == 0xfe80
        || (first & 0xff00) == 0xff00
        || (first == 0x2001 && segments[1] == 0x0db8))
}

pub fn lan_ipv4_addresses() -> Vec<Ipv4Addr> {
    interface_ipv4()
        .into_iter()
        .filter(|address| address.is_private())
        .collect()
}

pub fn interface_ipv4_addresses() -> Vec<Ipv4Addr> {
    interface_ipv4()
}

#[cfg(unix)]
fn interface_ipv4() -> Vec<Ipv4Addr> {
    let mut head: *mut libc::ifaddrs = std::ptr::null_mut();
    // SAFETY: getifaddrs writes a list it owns into `head`, which is freed
    // below with freeifaddrs and not touched after.
    if unsafe { libc::getifaddrs(&mut head) } != 0 {
        return Vec::new();
    }
    let mut addresses = Vec::new();
    let mut cursor = head;
    while !cursor.is_null() {
        // SAFETY: `cursor` is a non-null node of the list getifaddrs returned,
        // which stays valid until freeifaddrs.
        let entry = unsafe { &*cursor };
        cursor = entry.ifa_next;
        if entry.ifa_addr.is_null() {
            continue;
        }
        // SAFETY: a non-null `ifa_addr` points at a sockaddr whose family
        // says what it is; it is read as `sockaddr_in` only for AF_INET.
        let address = unsafe {
            if i32::from((*entry.ifa_addr).sa_family) != libc::AF_INET {
                continue;
            }
            *(entry.ifa_addr as *const libc::sockaddr_in)
        };
        addresses.push(Ipv4Addr::from(u32::from_be(address.sin_addr.s_addr)));
    }
    // SAFETY: `head` came from getifaddrs and is freed exactly once.
    unsafe { libc::freeifaddrs(head) };
    addresses.sort();
    addresses.dedup();
    addresses
}

// WHY: not read on Windows yet; callers fall back to the machine's hostname.
#[cfg(not(unix))]
fn interface_ipv4() -> Vec<Ipv4Addr> {
    Vec::new()
}
