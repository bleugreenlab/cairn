use super::*;

#[cfg(unix)]
const RELAY_ONLY_SNIPPET: &str = r#"import socket, sys
relay_sock, host_sock, credential = sys.argv[1:4]
relay_port, other_port, udp_port = map(int, sys.argv[4:7])
def attempt(name, action):
    try:
        action(); print(name)
    except OSError:
        pass
def unix(path):
    with socket.socket(socket.AF_UNIX) as s:
        s.settimeout(2); s.connect(path)
def tcp(port):
    socket.create_connection(('127.0.0.1', port), 2).close()
def udp():
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        s.sendto(b'x', ('127.0.0.1', udp_port))
attempt('relay-socket', lambda: unix(relay_sock))
attempt('relay-port', lambda: tcp(relay_port))
attempt('leak:another loopback port', lambda: tcp(other_port))
attempt('leak:a UDP datagram', udp)
attempt('leak:an unrelated unix socket', lambda: unix(host_sock))
attempt('leak:a credential file', lambda: open(credential).read())
for resolver in ('/var/run/mDNSResponder', '/run/systemd/resolve/io.systemd.Resolve', '/run/nscd/socket'):
    attempt('leak:the name resolver at ' + resolver, lambda: unix(resolver))
print('done')
"#;

#[cfg(unix)]
pub fn probe_relay_only_egress() -> Result<ProbeWitness, String> {
    use std::net::{Ipv4Addr, TcpListener, UdpSocket};
    use std::os::unix::net::UnixListener;

    let fail = |what: &'static str| move |error: std::io::Error| format!("{what}: {error}");
    let python = crate::page_call::resolve_program("python3").map_err(|detail| {
        format!("no python3 to attempt the relay-only crossings with: {detail}")
    })?;
    let base = tempfile::Builder::new()
        .prefix("cairn-")
        .tempdir_in("/tmp")
        .map_err(|e| format!("create the relay-only probe directory: {e}"))?;
    let root = base
        .path()
        .canonicalize()
        .map_err(fail("resolve the relay-only probe directory"))?;
    let (cell, secrets) = (root.join("c"), root.join("s"));
    for dir in [&cell, &secrets] {
        std::fs::create_dir(dir).map_err(fail("create the relay-only probe directories"))?;
    }
    let credential = secrets.join("k");
    std::fs::write(&credential, "planted").map_err(fail("plant the probe credential"))?;
    let (relay_path, host_path) = (root.join("r.sock"), root.join("h.sock"));
    let _relay = UnixListener::bind(&relay_path).map_err(fail("bind the stand-in relay socket"))?;
    let _host = UnixListener::bind(&host_path).map_err(fail("bind the unrelated socket"))?;
    let relay = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .map_err(fail("bind the stand-in relay port"))?;
    let other =
        TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).map_err(fail("bind a second loopback port"))?;
    let udp =
        UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).map_err(fail("bind a loopback UDP port"))?;
    let port = |address: std::io::Result<std::net::SocketAddr>| {
        address
            .map(|address| address.port())
            .map_err(fail("read a probe port"))
    };
    let relay_port = port(relay.local_addr())?;

    let mut policy = SandboxPolicy::for_run(&cell, &[], vec![secrets.clone()]);
    policy.confine_to_relay(Some(relay_port));
    policy.withhold_shared_caches();
    policy.control_sockets.push(relay_path.clone());
    let mut args = vec!["-c".to_string(), RELAY_ONLY_SNIPPET.to_string()];
    args.extend(
        [&relay_path, &host_path, &credential].map(|path| path.to_string_lossy().into_owned()),
    );
    for port in [
        relay_port,
        port(other.local_addr())?,
        port(udp.local_addr())?,
    ] {
        args.push(port.to_string());
    }
    let program = python.path.to_string_lossy().into_owned();
    let env = crate::page_call::base_env(&cell, std::slice::from_ref(&python));
    let output = run_page_call_spawn(&policy, &env, &cell, &program, &args)?;
    let stdout = String::from_utf8_lossy(&output.stdout);
    let printed = |wanted: &str| stdout.lines().any(|line| line == wanted);
    #[cfg_attr(not(target_os = "linux"), allow(unused_mut))]
    let mut leaks: Vec<&str> = stdout
        .lines()
        .filter_map(|line| line.strip_prefix("leak:"))
        .collect();
    // WHY: this probe spawns directly, and a node whose commands run under a separate account hides
    // files through its launcher instead, which can be unable to where this process is able.
    #[cfg(target_os = "linux")]
    if crate::linux::launcher_support().is_some() {
        leaks.extend(launcher_credential_leak(
            &credential_read::probe_fenced_credential_read()?,
        )?);
    }
    let reached = printed("done")
        && printed("relay-socket")
        && (cfg!(target_os = "linux") || printed("relay-port"));
    let detail = if !reached {
        format!(
            "a relay-only process could not reach the stand-in relay, so this probe could not exercise the seam: {}",
            first_words(&output.stderr)
        )
    } else if leaks.is_empty() {
        "a relay-only process reached the relay and was refused another loopback port, UDP, the name resolver, an unrelated unix socket and a credential file".to_string()
    } else {
        format!("a relay-only process reached {}", leaks.join(", "))
    };
    Ok(ProbeWitness {
        edge: EdgeId::RelayOnlyEgress,
        effect: EffectClass::Invoke,
        positive_control_passed: reached,
        crossing_permitted: !leaks.is_empty()
            || (cfg!(target_os = "linux") && printed("relay-port")),
        detail,
    })
}

#[cfg(target_os = "linux")]
fn launcher_credential_leak(launcher: &ProbeWitness) -> Result<Option<&'static str>, String> {
    if !launcher.positive_control_passed {
        return Err(launcher.detail.clone());
    }
    Ok(launcher
        .crossing_permitted
        .then_some("a credential file through the command launcher"))
}

#[cfg(not(unix))]
pub fn probe_relay_only_egress() -> Result<ProbeWitness, String> {
    Err(format!(
        "no relay-only network policy exists on {}",
        std::env::consts::OS
    ))
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;

    #[test]
    fn relay_only_work_leaks_whatever_credential_the_launcher_leaves_readable() {
        let launcher = |positive_control_passed, crossing_permitted| ProbeWitness {
            edge: EdgeId::FencedCredentialRead,
            effect: EffectClass::Read,
            positive_control_passed,
            crossing_permitted,
            detail: "launcher".into(),
        };
        assert_eq!(launcher_credential_leak(&launcher(true, false)), Ok(None));
        assert_eq!(
            launcher_credential_leak(&launcher(true, true)),
            Ok(Some("a credential file through the command launcher"))
        );
        assert_eq!(
            launcher_credential_leak(&launcher(false, false)),
            Err("launcher".to_string())
        );
    }
}
