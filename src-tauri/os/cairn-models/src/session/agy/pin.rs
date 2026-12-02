//! The Antigravity CLI version Cairn was verified against.
//!
//! `agy-pin.json` records the version the headless wire, the launch, and the
//! recorded fixtures were measured on. agy is the operator's own install:
//! Cairn never downloads, installs, updates, or shims it, so the pin is not a
//! package to fetch but the version a session requires the installed binary
//! to report. A different version is a setup error the operator resolves, not
//! something Cairn works around.

use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use crate::interface::session::SessionError;

const PIN: &str = include_str!("../../../agy-pin.json");

/// How long `agy --version` may take before the probe gives up.
const VERSION_PROBE_TIMEOUT: Duration = Duration::from_secs(15);

/// The version `agy-pin.json` names.
pub fn pinned_version() -> &'static str {
    static VERSION: OnceLock<String> = OnceLock::new();
    VERSION.get_or_init(|| {
        let pin: serde_json::Value = serde_json::from_str(PIN).expect("agy-pin.json is JSON");
        pin["version"]
            .as_str()
            .expect("agy-pin.json names a version")
            .to_string()
    })
}

/// Whether what `agy --version` printed is the pinned version.
pub fn check_reported_version(path: &str, reported: &str) -> Result<(), SessionError> {
    let reported = reported.trim();
    if reported == pinned_version() {
        return Ok(());
    }
    Err(SessionError::Setup(format!(
        "The Antigravity CLI at {path} reports version {reported:?}, but Cairn has been verified only against {}. Cairn never installs or updates agy: install {} yourself, or wait for Cairn to verify the newer version.",
        pinned_version(),
        pinned_version()
    )))
}

/// What `path --version` prints. Reads only the binary's own answer, with
/// the operator's environment; nothing under agy's state or sign-in.
pub fn installed_version(path: &Path) -> Result<String, SessionError> {
    let probe_failed = |why: String| {
        SessionError::Setup(format!(
            "Cairn could not ask {} for its version: {why}",
            path.display()
        ))
    };
    let mut child = Command::new(path)
        .arg("--version")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|error| probe_failed(error.to_string()))?;
    let deadline = Instant::now() + VERSION_PROBE_TIMEOUT;
    loop {
        match child.try_wait() {
            Ok(Some(_)) => break,
            Ok(None) if Instant::now() < deadline => std::thread::sleep(Duration::from_millis(50)),
            Ok(None) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(probe_failed(format!(
                    "it did not answer within {} seconds",
                    VERSION_PROBE_TIMEOUT.as_secs()
                )));
            }
            Err(error) => return Err(probe_failed(error.to_string())),
        }
    }
    let output = child
        .wait_with_output()
        .map_err(|error| probe_failed(error.to_string()))?;
    Ok(String::from_utf8_lossy(&output.stdout).trim().to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_pinned_version_passes() {
        assert!(check_reported_version("/bin/agy", &format!("{}\n", pinned_version())).is_ok());
        let error = check_reported_version("/bin/agy", "1.5.22").unwrap_err();
        assert!(matches!(error, SessionError::Setup(_)));
        assert!(error.to_string().contains("never installs or updates agy"));
        assert!(check_reported_version("/bin/agy", "").is_err());
    }
}
