use std::net::TcpListener;
use std::process::Command;

use crate::common;

struct Capability {
    name: &'static str,
    required: bool,
    present: bool,
    detail: String,
    remedy: Option<&'static str>,
}

fn first_line(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes)
        .lines()
        .next()
        .unwrap_or("")
        .trim()
        .to_string()
}

fn temp_write() -> Capability {
    let probe = tempfile::tempdir().and_then(|dir| {
        let path = dir.path().join("probe");
        std::fs::write(&path, b"ok")?;
        std::fs::read(&path).map(|_| dir.path().to_path_buf())
    });
    Capability {
        name: "temp-write",
        required: true,
        present: probe.is_ok(),
        detail: match &probe {
            Ok(dir) => format!("wrote and read back a file under {}", dir.display()),
            Err(error) => format!("{error}"),
        },
        remedy: None,
    }
}

fn loopback_bind() -> Capability {
    let bound = TcpListener::bind("127.0.0.1:0").and_then(|l| l.local_addr());
    Capability {
        name: "loopback-bind",
        required: true,
        present: bound.is_ok(),
        detail: match &bound {
            Ok(addr) => format!("bound {addr}"),
            Err(error) => format!("{error}"),
        },
        remedy: None,
    }
}

fn spawn_child() -> Capability {
    let status = Command::new("/bin/sh").args(["-c", "exit 7"]).status();
    let code = status.as_ref().ok().and_then(|s| s.code());
    Capability {
        name: "spawn-child",
        required: true,
        present: code == Some(7),
        detail: match (&status, code) {
            (Ok(_), Some(code)) => format!("/bin/sh exited {code}, asked for 7"),
            (Ok(_), None) => "child was signalled instead of exiting".to_string(),
            (Err(error), _) => format!("{error}"),
        },
        remedy: None,
    }
}

fn jj() -> Capability {
    // WHY: probed with resolve_jj, never the recording jj_bin() guard: a skip recorded
    // under this test's name would let the test runner rewrite its failure as a skip.
    let bin = common::resolve_jj();
    let version = bin.as_ref().and_then(|bin| {
        Command::new(bin)
            .arg("--version")
            .output()
            .ok()
            .map(|out| first_line(&out.stdout))
    });
    Capability {
        name: "jj",
        required: std::env::var_os(cairn_vcs::jj::testing::JJ_TESTS_OPTIONAL_ENV).is_none(),
        present: bin.is_some(),
        detail: match (bin, version) {
            (Some(bin), Some(version)) => format!("{version} at {bin}"),
            (Some(bin), None) => format!("resolved {bin} but could not read its version"),
            (None, _) => "no build-slot, explicit, or PATH jj resolvable".to_string(),
        },
        remedy: Some("bun run fetch:jj"),
    }
}

fn nested_sandbox_exec() -> Capability {
    let here = cairn_sandbox::nested_sandbox_here();
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as u64)
        .unwrap_or_default();
    Capability {
        name: "nested-sandbox-exec",
        required: false,
        present: here.available(),
        detail: here.report(now_ms),
        remedy: None,
    }
}

fn fence_markers() -> String {
    [
        "CAIRN_SANDBOXED",
        "CAIRN_WORKTREE",
        "CAIRN_RUN_ID",
        "CAIRN_CALLBACK_URL",
    ]
    .iter()
    .map(|name| match std::env::var(name) {
        Ok(value) if !value.is_empty() => format!("{name}=set"),
        _ => format!("{name}=unset"),
    })
    .collect::<Vec<_>>()
    .join(" ")
}

fn report(capabilities: &[Capability]) -> String {
    let mut out = String::from("lane capability report\n");
    for capability in capabilities {
        out.push_str(&format!(
            "  {} {:<20} {:<8} {}\n",
            if capability.present {
                '\u{2713}'
            } else {
                '\u{2717}'
            },
            capability.name,
            if capability.required {
                "required"
            } else {
                "reported"
            },
            capability.detail
        ));
    }
    out.push_str(&format!("  fence markers: {}\n", fence_markers()));
    for remedy in capabilities
        .iter()
        .filter(|capability| capability.required && !capability.present)
        .filter_map(|capability| capability.remedy)
    {
        out.push_str(&format!("  fix: {remedy}\n"));
    }
    out
}

#[test]
fn the_lane_grants_every_capability_this_suite_requires() {
    let capabilities = vec![
        temp_write(),
        loopback_bind(),
        spawn_child(),
        jj(),
        nested_sandbox_exec(),
    ];
    let missing: Vec<&str> = capabilities
        .iter()
        .filter(|capability| capability.required && !capability.present)
        .map(|capability| capability.name)
        .collect();
    assert!(
        missing.is_empty(),
        "this lane is missing a capability the suite depends on: {}.\n\n{}\nTests needing these \
         must NOT be skipped past a missing capability — that is how a coverage hole earns a green \
         checkmark (CAIRN-3164). Run the fix above, or route the suite to a lane that has it.",
        missing.join(", "),
        report(&capabilities)
    );
}
