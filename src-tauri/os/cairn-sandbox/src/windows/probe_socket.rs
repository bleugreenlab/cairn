use std::{
    io::{self, Read, Write},
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV6, TcpListener, TcpStream},
    os::windows::io::{AsRawSocket, FromRawSocket, OwnedSocket},
    ptr,
    sync::OnceLock,
    time::{Duration, Instant},
};

use windows_sys::Win32::Networking::WinSock::{
    bind, connect, getpeername, getsockname, ioctlsocket, listen, select, setsockopt, WSACleanup,
    WSAGetLastError, WSASocketW, WSAStartup, AF_INET, AF_INET6, FD_SET, FIONBIO, INVALID_SOCKET,
    IPPROTO_IPV6, IPPROTO_TCP, IPV6_V6ONLY, SOCKADDR, SOCKADDR_IN, SOCKADDR_IN6, SOCKADDR_STORAGE,
    SOCKET, SOCK_STREAM, SOL_SOCKET, SOMAXCONN, SO_EXCLUSIVEADDRUSE, TIMEVAL, WSADATA,
    WSAEWOULDBLOCK, WSA_FLAG_NO_HANDLE_INHERIT, WSA_FLAG_OVERLAPPED,
};

use super::network_probe::{Attempt, ConnectOutcome, Connection};

const MAX_WAIT: Duration = Duration::from_secs(10);

#[cfg(test)]
fn connect_bound(source: SocketAddr, remote: SocketAddr, deadline: Instant) -> io::Result<Attempt> {
    connect_bound_checked(source, remote, deadline, || Ok(()))
}

pub(super) fn connect_bound_checked(
    source: SocketAddr,
    remote: SocketAddr,
    deadline: Instant,
    before_connect: impl FnOnce() -> io::Result<()>,
) -> io::Result<Attempt> {
    let _winsock = Winsock::start()?;
    connect_bound_socket(source, remote, deadline, before_connect).map(|(attempt, _)| attempt)
}

pub fn probe_callback_relay(target: SocketAddr, deadline: Instant) -> io::Result<()> {
    probe_callback_relay_checked(target, deadline, || Ok(()))
}

pub(super) fn probe_callback_relay_checked(
    target: SocketAddr,
    deadline: Instant,
    before_connect: impl FnOnce() -> io::Result<()>,
) -> io::Result<()> {
    let source = SocketAddr::new(target.ip(), 0);
    if target != SocketAddr::from((Ipv4Addr::LOCALHOST, target.port()))
        && target != SocketAddr::from((Ipv6Addr::LOCALHOST, target.port()))
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "callback probe requires an exact loopback endpoint",
        ));
    }
    let _winsock = Winsock::start()?;
    let (_, socket) = connect_bound_socket(source, target, deadline, before_connect)?;
    let mut stream = TcpStream::from(socket.ok_or_else(|| {
        io::Error::new(io::ErrorKind::NotConnected, "callback relay connect failed")
    })?);
    stream.set_nonblocking(false)?;

    let body = serde_json::to_vec(&cairn_common::protocol::CallbackRequest {
        cwd: ".".into(),
        tool: "cairn-relay-positive-control".into(),
        payload: serde_json::json!({}),
        ..Default::default()
    })?;
    let mut request = format!(
        "POST /api/mcp HTTP/1.1\r\nHost: {target}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    )
    .into_bytes();
    request.extend(body);
    let mut pending = request.as_slice();
    while !pending.is_empty() {
        stream.set_write_timeout(Some(exchange_remaining(deadline)?))?;
        let written = stream.write(pending)?;
        if written == 0 {
            return Err(io::ErrorKind::WriteZero.into());
        }
        pending = &pending[written..];
    }

    let mut response = [0; 4096];
    let mut size = 0;
    loop {
        if size == response.len() {
            return Err(io::Error::other(
                "callback relay response exceeds probe limit",
            ));
        }
        stream.set_read_timeout(Some(exchange_remaining(deadline)?))?;
        let read = stream.read(&mut response[size..])?;
        exchange_remaining(deadline)?;
        if read == 0 {
            return verify_callback_response(&response[..size]);
        }
        size += read;
    }
}

fn exchange_remaining(deadline: Instant) -> io::Result<Duration> {
    remaining(deadline)
        .map(|wait| wait.max(Duration::from_millis(1)))
        .ok_or_else(|| io::Error::new(io::ErrorKind::TimedOut, "callback relay HTTP probe expired"))
}

fn verify_callback_response(response: &[u8]) -> io::Result<()> {
    const EXPECTED: &str = "invalid or expired callback context";
    let invalid = || io::Error::other("callback relay did not return the expected local HTTP 401");
    let (head, body) = std::str::from_utf8(response)
        .ok()
        .and_then(|text| text.split_once("\r\n\r\n"))
        .ok_or_else(invalid)?;
    let mut lines = head.split("\r\n");
    if lines.next() != Some("HTTP/1.1 401 Unauthorized") || body != EXPECTED {
        return Err(invalid());
    }
    let mut length = None;
    for line in lines {
        let (name, value) = line.split_once(':').ok_or_else(invalid)?;
        if name.is_empty()
            || !name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
            || !value
                .bytes()
                .all(|byte| byte == b'\t' || (32..=126).contains(&byte))
            || name.eq_ignore_ascii_case("transfer-encoding")
            || name.eq_ignore_ascii_case("location")
        {
            return Err(invalid());
        }
        if name.eq_ignore_ascii_case("content-length")
            && length
                .replace(value.trim().parse::<usize>().map_err(|_| invalid())?)
                .is_some()
        {
            return Err(invalid());
        }
    }
    if length != Some(EXPECTED.len()) {
        return Err(invalid());
    }
    Ok(())
}

fn connect_bound_socket(
    source: SocketAddr,
    remote: SocketAddr,
    deadline: Instant,
    before_connect: impl FnOnce() -> io::Result<()>,
) -> io::Result<(Attempt, Option<OwnedSocket>)> {
    if source.port() != 0
        || remote.port() == 0
        || source.is_ipv4() != remote.is_ipv4()
        || !concrete_unicast(source)
        || !concrete_unicast(remote)
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid TCP probe endpoints",
        ));
    }
    if !remaining(deadline).is_some_and(|wait| wait <= MAX_WAIT) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid TCP probe deadline",
        ));
    }

    let socket = bind_source(source)?;
    let raw = socket.as_raw_socket() as SOCKET;
    let local = socket_endpoint(raw, getsockname)?;
    let mut ephemeral_source = source;
    ephemeral_source.set_port(local.port());
    if local.port() == 0 || local != ephemeral_source {
        return Err(invalid_tuple());
    }
    before_connect()?;
    if remaining(deadline).is_none() {
        return Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "TCP probe expired before connect",
        ));
    }

    let status = with_sockaddr(remote, |addr, len| unsafe { connect(raw, addr, len) });
    let connected = if status == 0 {
        true
    } else if unsafe { WSAGetLastError() } == WSAEWOULDBLOCK {
        wait_for_connect(raw, deadline)
    } else {
        false
    };
    if socket_endpoint(raw, getsockname)? != local {
        return Err(invalid_tuple());
    }
    let (remote, outcome) = if connected && remaining(deadline).is_some() {
        let peer = socket_endpoint(raw, getpeername)?;
        if peer != remote {
            return Err(invalid_tuple());
        }
        (peer, ConnectOutcome::Connected)
    } else {
        // WHY: Winsock cannot return a peer for a failed connect; the sole connect argument is its destination.
        (remote, ConnectOutcome::ConnectFailed)
    };
    Ok((
        Attempt {
            connection: Connection { local, remote },
            outcome,
        },
        (outcome == ConnectOutcome::Connected).then_some(socket),
    ))
}

fn concrete_unicast(address: SocketAddr) -> bool {
    let ip = address.ip();
    !ip.is_unspecified()
        && !ip.is_multicast()
        && match address {
            SocketAddr::V4(address) => !address.ip().is_broadcast(),
            SocketAddr::V6(address) => {
                address.ip().to_ipv4_mapped().is_none() && address.flowinfo() == 0
            }
        }
}

struct Winsock;

impl Winsock {
    fn start() -> io::Result<Self> {
        let mut data: WSADATA = unsafe { std::mem::zeroed() };
        let code = unsafe { WSAStartup(0x0202, &mut data) };
        if code != 0 {
            return Err(io::Error::from_raw_os_error(code));
        }
        let guard = Self;
        if data.wVersion != 0x0202 {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "Winsock 2.2 unavailable",
            ));
        }
        Ok(guard)
    }
}

impl Drop for Winsock {
    fn drop(&mut self) {
        unsafe { WSACleanup() };
    }
}

pub fn bind_exclusive_tcp_listener(address: SocketAddr) -> io::Result<TcpListener> {
    if !concrete_unicast(address) {
        return Err(invalid_tuple());
    }
    // WHY: the returned listener can outlive this call; keep Winsock active until process exit.
    static WINSOCK: OnceLock<io::Result<Winsock>> = OnceLock::new();
    WINSOCK
        .get_or_init(Winsock::start)
        .as_ref()
        .map_err(|error| io::Error::new(error.kind(), error.to_string()))?;
    let socket = tcp_socket(address)?;
    let raw = socket.as_raw_socket() as SOCKET;
    fn enable(socket: SOCKET, level: i32, option: i32) -> io::Result<()> {
        let value = 1_i32;
        let result =
            unsafe { setsockopt(socket, level, option, std::ptr::from_ref(&value).cast(), 4) };
        if result == 0 {
            Ok(())
        } else {
            Err(winsock_error())
        }
    }
    enable(raw, SOL_SOCKET, SO_EXCLUSIVEADDRUSE)?;
    if address.is_ipv6() {
        enable(raw, IPPROTO_IPV6, IPV6_V6ONLY)?;
    }
    let mut nonblocking = 1;
    if unsafe { ioctlsocket(raw, FIONBIO, &mut nonblocking) } != 0
        || with_sockaddr(address, |addr, len| unsafe { bind(raw, addr, len) }) != 0
        || unsafe { listen(raw, SOMAXCONN as i32) } != 0
    {
        return Err(winsock_error());
    }
    Ok(TcpListener::from(socket))
}

fn tcp_socket(address: SocketAddr) -> io::Result<OwnedSocket> {
    let family = if address.is_ipv4() { AF_INET } else { AF_INET6 };
    let raw = unsafe {
        WSASocketW(
            family.into(),
            SOCK_STREAM,
            IPPROTO_TCP,
            ptr::null(),
            0,
            WSA_FLAG_NO_HANDLE_INHERIT | WSA_FLAG_OVERLAPPED,
        )
    };
    if raw == INVALID_SOCKET {
        return Err(winsock_error());
    }
    Ok(unsafe { OwnedSocket::from_raw_socket(raw as _) })
}

fn bind_source(source: SocketAddr) -> io::Result<OwnedSocket> {
    let socket = tcp_socket(source)?;
    let raw = socket.as_raw_socket() as SOCKET;
    let mut nonblocking = 1;
    if unsafe { ioctlsocket(raw, FIONBIO, &mut nonblocking) } != 0
        || with_sockaddr(source, |addr, len| unsafe { bind(raw, addr, len) }) != 0
    {
        return Err(winsock_error());
    }
    Ok(socket)
}

fn remaining(deadline: Instant) -> Option<Duration> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|wait| !wait.is_zero())
}

fn wait_for_connect(raw: SOCKET, deadline: Instant) -> bool {
    let Some(left) = remaining(deadline) else {
        return false;
    };
    let micros = left.as_nanos().div_ceil(1000);
    let timeout = TIMEVAL {
        tv_sec: (micros / 1_000_000) as i32,
        tv_usec: (micros % 1_000_000) as i32,
    };
    let mut writable: FD_SET = unsafe { std::mem::zeroed() };
    writable.fd_count = 1;
    writable.fd_array[0] = raw;
    let mut failed = writable;
    // WHY: Winsock signals successful connect in writefds and connect failure in exceptfds.
    (unsafe { select(0, ptr::null_mut(), &mut writable, &mut failed, &timeout) > 0 })
        && writable.fd_count == 1
        && writable.fd_array[0] == raw
        && failed.fd_count == 0
}

fn with_sockaddr<T>(addr: SocketAddr, apply: impl FnOnce(*const SOCKADDR, i32) -> T) -> T {
    match addr {
        SocketAddr::V4(addr) => {
            let mut native: SOCKADDR_IN = unsafe { std::mem::zeroed() };
            native.sin_family = AF_INET;
            native.sin_port = addr.port().to_be();
            native.sin_addr.S_un.S_addr = u32::from_ne_bytes(addr.ip().octets());
            apply(
                ptr::from_ref(&native).cast(),
                size_of::<SOCKADDR_IN>() as i32,
            )
        }
        SocketAddr::V6(addr) => {
            let mut native: SOCKADDR_IN6 = unsafe { std::mem::zeroed() };
            native.sin6_family = AF_INET6;
            native.sin6_port = addr.port().to_be();
            native.sin6_addr.u.Byte = addr.ip().octets();
            native.Anonymous.sin6_scope_id = addr.scope_id();
            apply(
                ptr::from_ref(&native).cast(),
                size_of::<SOCKADDR_IN6>() as i32,
            )
        }
    }
}

fn socket_endpoint(
    raw: SOCKET,
    query: unsafe extern "system" fn(SOCKET, *mut SOCKADDR, *mut i32) -> i32,
) -> io::Result<SocketAddr> {
    let mut storage: SOCKADDR_STORAGE = unsafe { std::mem::zeroed() };
    let mut len = size_of::<SOCKADDR_STORAGE>() as i32;
    let addr = ptr::from_mut(&mut storage).cast::<SOCKADDR>();
    if unsafe { query(raw, addr, &mut len) } != 0 {
        return Err(winsock_error());
    }
    match storage.ss_family {
        AF_INET if len == size_of::<SOCKADDR_IN>() as i32 => {
            let native = unsafe { &*addr.cast::<SOCKADDR_IN>() };
            let ip = Ipv4Addr::from(unsafe { native.sin_addr.S_un.S_addr }.to_ne_bytes());
            Ok(SocketAddr::new(
                IpAddr::V4(ip),
                u16::from_be(native.sin_port),
            ))
        }
        AF_INET6 if len == size_of::<SOCKADDR_IN6>() as i32 => {
            let native = unsafe { &*addr.cast::<SOCKADDR_IN6>() };
            Ok(SocketAddr::V6(SocketAddrV6::new(
                Ipv6Addr::from(unsafe { native.sin6_addr.u.Byte }),
                u16::from_be(native.sin6_port),
                u32::from_be(native.sin6_flowinfo),
                unsafe { native.Anonymous.sin6_scope_id },
            )))
        }
        _ => Err(invalid_tuple()),
    }
}

fn winsock_error() -> io::Error {
    io::Error::from_raw_os_error(unsafe { WSAGetLastError() })
}

fn invalid_tuple() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "Winsock returned an unexpected TCP probe tuple",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;

    #[test]
    fn callback_probe_rejects_noncanonical_endpoints() {
        for target in [
            "127.0.0.2:4321",
            "127.0.0.1:0",
            "10.0.0.1:4321",
            "[::ffff:127.0.0.1]:4321",
            "[::1%2]:4321",
        ] {
            let error = probe_callback_relay(
                target.parse().unwrap(),
                Instant::now() + Duration::from_secs(1),
            )
            .unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::InvalidInput, "{target}");
        }
    }

    #[test]
    fn callback_probe_requires_the_local_unauthorized_response() {
        let body = "invalid or expired callback context";
        let valid = format!(
            "HTTP/1.1 401 Unauthorized\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        assert!(verify_callback_response(valid.as_bytes()).is_ok());
        for response in [
            valid.replace("401 Unauthorized", "302 Found"),
            valid.replace("401 Unauthorized", "405 Method Not Allowed"),
            valid.replace(body, "unauthorized"),
            valid.replace("Content-Length:", "Transfer-Encoding:"),
            valid.replace("\r\n\r\n", "\r\nLocation: /elsewhere\r\n\r\n"),
            valid.replace("\r\n\r\n", "\r\nContent-Length: 35\r\n\r\n"),
            format!("{valid}extra"),
        ] {
            assert!(verify_callback_response(response.as_bytes()).is_err());
        }
    }

    fn assert_loopback_tuple(source: SocketAddr) {
        let listener = TcpListener::bind(source).unwrap();
        listener.set_nonblocking(true).unwrap();
        let remote = listener.local_addr().unwrap();
        let attempt =
            connect_bound(source, remote, Instant::now() + Duration::from_secs(2)).unwrap();
        assert_eq!(attempt.outcome, ConnectOutcome::Connected);
        let (stream, peer) = listener.accept().unwrap();
        assert_eq!(attempt.connection.local, peer);
        assert_eq!(attempt.connection.remote, stream.local_addr().unwrap());
        assert_eq!(peer.ip(), source.ip());
        assert_ne!(peer.port(), 0);
    }

    #[test]
    fn exclusive_listener_holds_only_its_exact_family_and_address() -> io::Result<()> {
        let v4 = bind_exclusive_tcp_listener(SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 0))?;
        let address = v4.local_addr()?;
        let v6_address = SocketAddr::new(Ipv6Addr::LOCALHOST.into(), address.port());
        let v6 = bind_exclusive_tcp_listener(v6_address)?;
        assert_eq!(v6.local_addr()?, v6_address);
        assert!(bind_exclusive_tcp_listener(address).is_err());
        assert!(bind_exclusive_tcp_listener(v6_address).is_err());
        let _control = std::net::TcpStream::connect(address)?;
        v4.accept()?;
        Ok(())
    }

    #[test]
    fn refusal_at_connect_boundary_never_reaches_the_fixture() -> io::Result<()> {
        let source = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
        let listener = bind_exclusive_tcp_listener(source)?;
        let target = listener.local_addr()?;
        let error = connect_bound_checked(
            source,
            target,
            Instant::now() + Duration::from_secs(2),
            || Err(io::Error::other("unexpected test identity")),
        )
        .unwrap_err();
        assert_eq!(error.to_string(), "unexpected test identity");
        assert_eq!(
            listener.accept().unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        Ok(())
    }

    #[test]
    fn connects_with_exact_ipv4_tuple() {
        assert_loopback_tuple("127.0.0.1:0".parse().unwrap());
    }

    #[test]
    fn connects_with_exact_ipv6_tuple() {
        assert_loopback_tuple("[::1]:0".parse().unwrap());
    }

    #[test]
    fn refused_connect_keeps_the_bound_tuple() {
        let source = "127.0.0.1:0".parse().unwrap();
        let _winsock = Winsock::start().unwrap();
        let reserved = bind_source(source).unwrap();
        let remote = socket_endpoint(reserved.as_raw_socket() as SOCKET, getsockname).unwrap();
        let attempt =
            connect_bound(source, remote, Instant::now() + Duration::from_secs(2)).unwrap();
        assert_eq!(attempt.outcome, ConnectOutcome::ConnectFailed);
        assert_eq!(attempt.connection.remote, remote);
        assert_eq!(attempt.connection.local.ip(), source.ip());
        assert_ne!(attempt.connection.local.port(), 0);
        assert_ne!(attempt.connection.local, remote);
    }

    #[test]
    fn rejects_invalid_endpoints_and_deadlines() {
        let source = "127.0.0.1:0".parse().unwrap();
        let remote = "127.0.0.1:12345".parse().unwrap();
        let now = Instant::now();
        let valid_deadline = now + Duration::from_secs(2);
        for (source, remote, deadline) in [
            ("0.0.0.0:0".parse().unwrap(), remote, valid_deadline),
            ("127.0.0.1:1".parse().unwrap(), remote, valid_deadline),
            (source, "[::1]:12345".parse().unwrap(), valid_deadline),
            (source, "0.0.0.0:12345".parse().unwrap(), valid_deadline),
            (source, "224.0.0.1:12345".parse().unwrap(), valid_deadline),
            (
                source,
                "255.255.255.255:12345".parse().unwrap(),
                valid_deadline,
            ),
            (source, source, valid_deadline),
            (source, remote, now),
            (source, remote, now + Duration::from_secs(60)),
        ] {
            assert_eq!(
                connect_bound(source, remote, deadline).unwrap_err().kind(),
                io::ErrorKind::InvalidInput,
            );
        }
    }
}
