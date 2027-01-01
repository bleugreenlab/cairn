use crate::page_call::{base_env, prepare_dir, resolve_program};
use crate::SandboxPolicy;
use std::io::{Read, Write};
use std::net::{Ipv4Addr, TcpListener};
use std::os::unix::net::UnixListener;

const TOOLS: &str = r#"set -e
git init -q --initial-branch=main repo
cd repo
echo one > file
git add file
git -c user.name=t -c user.email=t@example.com commit -qm one
git log --format=git:%s
bun -e '
const answer = await fetch("http://cairn/", { unix: process.env.RELAY });
console.log("relay:" + await answer.text());
for (const url of [`http://127.0.0.1:${process.env.OTHER}/`, "http://cairn.invalid/"]) {
  try { await fetch(url); console.log("leak:" + url); } catch { console.log("refused"); }
}
'
"#;

#[test]
fn git_and_bun_work_with_only_the_relay_live() {
    if crate::skip_without_nested_sandbox("git_and_bun_work_with_only_the_relay_live") {
        return;
    }
    // WHY: a unix socket's whole path has about 100 bytes, which a lane's temp directory can use up.
    let root = tempfile::Builder::new()
        .prefix("cr")
        .tempdir_in(if cfg!(target_os = "macos") {
            "/private/tmp"
        } else {
            "/tmp"
        })
        .or_else(|_| tempfile::tempdir())
        .unwrap();
    let root = root.path().canonicalize().unwrap();
    let cell = root.join("c");
    prepare_dir(&cell).unwrap();
    let socket = root.join("r");
    let relay = UnixListener::bind(&socket).unwrap();
    let other = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let other_port = other.local_addr().unwrap().port();
    std::thread::spawn(move || {
        let (mut stream, _) = relay.accept().unwrap();
        let mut request = [0u8; 4096];
        let _ = stream.read(&mut request).unwrap();
        stream
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
            .unwrap();
    });

    let mut policy = SandboxPolicy::for_run(&cell, &[], Vec::new());
    policy.confine_to_relay(None);
    policy.withhold_shared_caches();
    policy.control_sockets.push(socket.clone());
    let mut env = base_env(&cell, &[resolve_program("bun").unwrap()]);
    env.push(("RELAY".into(), socket.to_string_lossy().into_owned()));
    env.push(("OTHER".into(), other_port.to_string()));
    let args = ["-c".to_string(), TOOLS.to_string()];
    let output =
        crate::containment::run_page_call_spawn(&policy, &env, &cell, "/bin/sh", &args).unwrap();
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        "git:one\nrelay:ok\nrefused\nrefused\n",
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}
