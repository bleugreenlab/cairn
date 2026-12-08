//! All-platform, all-features metadata for dependency-boundary tests.
//! Included as source so even leaf crates' dev graphs gain no workspace edge.
use serde_json::Value;
use std::path::Path;

pub fn metadata(manifest: &Path) -> Result<Value, String> {
    resolve_with(|args| {
        let output = std::process::Command::new(env!("CARGO"))
            .args(args)
            .arg("--manifest-path")
            .arg(manifest)
            .output()
            .map_err(|err| err.to_string())?;
        if output.status.success() {
            Ok(output.stdout)
        } else {
            Err(String::from_utf8_lossy(&output.stderr).trim().to_string())
        }
    })
}

fn resolve_with(mut run: impl FnMut(&[&str]) -> Result<Vec<u8>, String>) -> Result<Value, String> {
    let args = [
        "metadata",
        "--offline",
        "--locked",
        "--all-features",
        "--format-version",
        "1",
    ];
    let bytes = match run(&args) {
        Ok(bytes) => bytes,
        Err(err) if cold_cache(&err) => {
            let fetch = run(&["fetch", "--locked"]);
            // Retry exactly once, even if fetch failed: another process may have
            // populated the cache meanwhile. Preserve fetch's cause if it did not.
            run(&args).map_err(|retry| {
                let fetch_error = fetch.err().map(|err| format!("\ncargo fetch: {err}")).unwrap_or_default();
                format!("cargo metadata could not resolve the workspace after cargo fetch --locked: {retry}{fetch_error}")
            })?
        }
        Err(err) => {
            return Err(format!(
                "cargo metadata could not resolve the workspace: {err}"
            ))
        }
    };
    serde_json::from_slice(&bytes)
        .map_err(|err| format!("cargo metadata returned invalid workspace JSON: {err}"))
}

fn cold_cache(stderr: &str) -> bool {
    // Keep the same three Cargo diagnostics as scripts/lib/lockfile-check.ts:
    // missing registry archives, git checkouts, and registry index entries.
    [
        "--offline was specified",
        "offline mode (--offline)",
        "offline mode (via `--offline`)",
    ]
    .iter()
    .any(|message| stderr.contains(message))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cache_gaps_warm_once_but_other_failures_do_not() {
        let graph = resolve_with(|args| {
            assert_eq!(args[0], "metadata");
            assert!(args.contains(&"--all-features"));
            assert!(args.contains(&"--locked"));
            assert!(args.contains(&"--offline"));
            Ok(br#"{"warm":true}"#.to_vec())
        })
        .unwrap();
        assert_eq!(graph["warm"], true);
        for diagnostic in [
            "attempting to make an HTTP request, but --offline was specified",
            "you are in the offline mode (--offline)",
            "offline mode (via `--offline`)",
        ] {
            let mut calls = 0;
            let graph = resolve_with(|args| {
                calls += 1;
                if calls == 2 {
                    assert_eq!(args[0], "fetch");
                    assert!(args.contains(&"--locked"));
                    assert!(!args.contains(&"--offline"));
                } else {
                    assert_eq!(args[0], "metadata");
                    assert!(args.contains(&"--all-features"));
                    assert!(args.contains(&"--offline"));
                    assert!(args.contains(&"--locked"));
                }
                match calls {
                    1 => Err(diagnostic.into()),
                    2 => Ok(Vec::new()),
                    3 => Ok(br#"{"resolved":true}"#.to_vec()),
                    _ => panic!("retried more than once"),
                }
            })
            .unwrap();
            assert_eq!(graph["resolved"], true);
            assert_eq!(calls, 3);
        }
        let mut calls = 0;
        assert!(resolve_with(|_| {
            calls += 1;
            Err("lock file needs to be updated but --locked was passed".into())
        })
        .is_err());
        assert_eq!(calls, 1);
    }

    #[test]
    fn failed_warm_reports_resolution_not_a_boundary_verdict() {
        let mut calls = 0;
        let err = resolve_with(|_| {
            calls += 1;
            Err(if calls == 2 {
                "network unavailable"
            } else {
                "attempting to make an HTTP request, but --offline was specified"
            }
            .into())
        })
        .unwrap_err();
        assert_eq!(calls, 3);
        assert!(err.starts_with(
            "cargo metadata could not resolve the workspace after cargo fetch --locked:"
        ));
        assert!(err.contains("network unavailable"));
    }
}
