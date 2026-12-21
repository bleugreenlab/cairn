use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::time::{SystemTime, UNIX_EPOCH};

pub const MARKER_FILENAME: &str = "abnormal-exit.json";

const MACOS_CRASH_REPORT_DIR: &str = "Library/Logs/DiagnosticReports";

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AbnormalExit {
    pub at_unix_ms: u64,
    pub pid: u32,
    pub reason: String,
}

impl AbnormalExit {
    pub fn new(pid: u32, reason: String) -> Self {
        Self {
            at_unix_ms: unix_time_ms(),
            pid,
            reason,
        }
    }

    pub fn elapsed_ms(&self, now_unix_ms: u64) -> u64 {
        now_unix_ms.saturating_sub(self.at_unix_ms)
    }
}

fn unix_time_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or_default()
}

pub fn marker_path(data_dir: &Path) -> PathBuf {
    data_dir.join(MARKER_FILENAME)
}

pub fn record(data_dir: &Path, exit: &AbnormalExit) {
    let path = marker_path(data_dir);
    let Ok(encoded) = serde_json::to_vec_pretty(exit) else {
        return;
    };
    if let Err(error) = std::fs::write(&path, encoded) {
        tracing::warn!(
            "Could not record abnormal exit marker at {}: {error}",
            path.display()
        );
    }
}

pub fn take_marker(data_dir: &Path) -> Option<AbnormalExit> {
    let path = marker_path(data_dir);
    let adopted = match std::fs::read(&path) {
        Ok(bytes) => match serde_json::from_slice::<AbnormalExit>(&bytes) {
            Ok(exit) => Some(exit),
            Err(error) => {
                tracing::warn!(
                    "Ignoring unreadable abnormal exit marker at {}: {error}",
                    path.display()
                );
                None
            }
        },
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => {
            tracing::warn!(
                "Could not read abnormal exit marker at {}: {error}",
                path.display()
            );
            None
        }
    };
    if path.exists() {
        let _ = std::fs::remove_file(&path);
    }
    adopted
}

pub fn adopt_predecessor(data_dir: &Path) -> Option<&'static AbnormalExit> {
    let _ = PREDECESSOR.set(take_marker(data_dir));
    predecessor()
}

static PREDECESSOR: OnceLock<Option<AbnormalExit>> = OnceLock::new();

pub fn predecessor() -> Option<&'static AbnormalExit> {
    PREDECESSOR.get().and_then(|exit| exit.as_ref())
}

pub fn crash_report_for(exit: &AbnormalExit) -> Option<PathBuf> {
    let home = std::env::var_os("HOME")?;
    crash_report_in(&PathBuf::from(home).join(MACOS_CRASH_REPORT_DIR), exit)
}

const CRASH_REPORT_WINDOW_MS: u64 = 10 * 60 * 1_000;

fn crash_report_in(reports: &Path, exit: &AbnormalExit) -> Option<PathBuf> {
    let mut best: Option<(u64, PathBuf)> = None;
    for entry in std::fs::read_dir(reports).ok()? {
        let Ok(entry) = entry else { continue };
        let path = entry.path();
        let names_a_runner = path
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| name.starts_with("cairn-orch-") && name.ends_with(".ips"));
        if !names_a_runner {
            continue;
        }
        let Ok(written_at) = entry.metadata().and_then(|meta| meta.modified()) else {
            continue;
        };
        let written_unix_ms = written_at
            .duration_since(UNIX_EPOCH)
            .map(|elapsed| u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX))
            .unwrap_or_default();
        if written_unix_ms < exit.at_unix_ms
            || written_unix_ms - exit.at_unix_ms > CRASH_REPORT_WINDOW_MS
        {
            continue;
        }
        if reported_pid(&path) != Some(exit.pid) {
            continue;
        }
        if best
            .as_ref()
            .is_none_or(|(best_at, _)| written_unix_ms < *best_at)
        {
            best = Some((written_unix_ms, path));
        }
    }
    best.map(|(_, path)| path)
}

fn reported_pid(path: &Path) -> Option<u32> {
    let text = std::fs::read_to_string(path).ok()?;
    let (_header, body) = text.split_once('\n')?;
    let parsed: serde_json::Value = serde_json::from_str(body).ok()?;
    u32::try_from(parsed.get("pid")?.as_u64()?).ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn taking_the_marker_reports_it_exactly_once() {
        let dir = tempfile::tempdir().unwrap();
        let exit = AbnormalExit::new(7, "aborted".to_string());
        record(dir.path(), &exit);

        assert_eq!(take_marker(dir.path()), Some(exit));
        assert!(
            !marker_path(dir.path()).exists(),
            "reading must consume the marker"
        );
        assert_eq!(
            take_marker(dir.path()),
            None,
            "one abort must not be reported by two boots"
        );
    }

    fn write_report(dir: &Path, name: &str, pid: u32) -> PathBuf {
        let path = dir.join(name);
        std::fs::write(
            &path,
            format!(
                "{{\"app_name\":\"cairn-orch\"}}\n{{\"pid\":{pid},\"procName\":\"cairn-orch\"}}"
            ),
        )
        .unwrap();
        path
    }

    #[test]
    fn a_crash_report_is_attributed_by_the_pid_that_died() {
        let dir = tempfile::tempdir().unwrap();
        let exit = AbnormalExit::new(74402, "aborted".to_string());

        write_report(dir.path(), "cairn-orch-2026-08-01-153830.ips", 99999);
        std::thread::sleep(Duration::from_millis(20));
        let ours = write_report(dir.path(), "cairn-orch-2026-08-01-153834.ips", 74402);

        assert_eq!(crash_report_in(dir.path(), &exit), Some(ours));
    }

    #[test]
    fn an_unattributable_report_is_not_offered_as_this_abort() {
        let dir = tempfile::tempdir().unwrap();
        let exit = AbnormalExit::new(74402, "aborted".to_string());
        write_report(dir.path(), "cairn-orch-2026-08-01-153834.ips", 12345);
        std::fs::write(dir.path().join("cairn-orch-2026-08-01-153835.ips"), b"junk").unwrap();
        assert_eq!(crash_report_in(dir.path(), &exit), None);
    }

    #[test]
    fn a_report_outside_the_window_is_not_attributed_to_an_old_abort() {
        let dir = tempfile::tempdir().unwrap();
        let mut exit = AbnormalExit::new(74402, "aborted".to_string());
        let report = write_report(dir.path(), "cairn-orch-2026-08-01-153834.ips", 74402);
        exit.at_unix_ms = report
            .metadata()
            .unwrap()
            .modified()
            .unwrap()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis()
            .try_into()
            .unwrap();
        assert!(crash_report_in(dir.path(), &exit).is_some());

        exit.at_unix_ms -= CRASH_REPORT_WINDOW_MS + 60_000;
        assert_eq!(crash_report_in(dir.path(), &exit), None);
    }

    #[test]
    fn an_unreadable_marker_is_cleared_rather_than_left_to_repeat() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(marker_path(dir.path()), b"{ not json").unwrap();
        assert_eq!(take_marker(dir.path()), None);
        assert!(!marker_path(dir.path()).exists());
    }
}
