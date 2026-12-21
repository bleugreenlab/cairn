use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

pub const RETIRED_EXECUTOR_HOMES_FILE: &str = "retired-executor-homes.json";

pub const PRE_INVERSION_EXECUTOR_HOME: &str = ".cairn-executor";

pub const PRE_RENAME_RUNNER_HOME: &str = ".cairn";

pub const PRE_INVERSION_OWNER_FILE_PREFIX: &str = ".cairn-executor-owner";

// WHY: the storage rung removes this marker last, so a reclamation interrupted
// after `build-slots/` is gone still recognizes the home as retired.
pub const RETIRED_HOME_MARKER: &str = ".cairn-retired-executor-home";

pub fn write_retired_home_marker(home: &Path, executor_home: &Path) -> Result<(), String> {
    let path = home.join(RETIRED_HOME_MARKER);
    std::fs::write(&path, format!("{}\n", executor_home.display()))
        .map_err(|error| format!("write {}: {error}", path.display()))
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct RetiredExecutorHome {
    pub path: PathBuf,
    pub retired_at_unix_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supervisor: Option<String>,
    pub runner_state: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reclaimed_at_unix_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bytes_freed: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stopped_at: Option<PathBuf>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct RetiredExecutorHomesRecord {
    #[serde(default)]
    homes: Vec<RetiredExecutorHome>,
}

pub fn retired_homes_path(executor_home: &Path) -> PathBuf {
    executor_home.join(RETIRED_EXECUTOR_HOMES_FILE)
}

pub fn read_retired_homes(executor_home: &Path) -> Result<Vec<RetiredExecutorHome>, String> {
    let path = retired_homes_path(executor_home);
    match std::fs::read(&path) {
        Ok(bytes) => serde_json::from_slice::<RetiredExecutorHomesRecord>(&bytes)
            .map(|record| record.homes)
            .map_err(|error| format!("parse {}: {error}", path.display())),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(error) => Err(format!("read {}: {error}", path.display())),
    }
}

fn write_retired_homes(
    executor_home: &Path,
    homes: Vec<RetiredExecutorHome>,
) -> Result<(), String> {
    let path = retired_homes_path(executor_home);
    let partial = executor_home.join(format!("{RETIRED_EXECUTOR_HOMES_FILE}.partial"));
    let bytes = serde_json::to_vec_pretty(&RetiredExecutorHomesRecord { homes })
        .map_err(|error| format!("encode retired homes: {error}"))?;
    std::fs::create_dir_all(executor_home)
        .map_err(|error| format!("create {}: {error}", executor_home.display()))?;
    std::fs::write(&partial, bytes)
        .and_then(|()| std::fs::rename(&partial, &path))
        .map_err(|error| {
            let _ = std::fs::remove_file(&partial);
            format!("write {}: {error}", path.display())
        })
}

pub fn record_retired_homes(
    executor_home: &Path,
    retired: &[RetiredExecutorHome],
) -> Result<(), String> {
    let mut homes = read_retired_homes(executor_home)?;
    let before = homes.len();
    for entry in retired {
        if !homes.iter().any(|known| known.path == entry.path) {
            homes.push(entry.clone());
        }
    }
    if homes.len() == before {
        return Ok(());
    }
    write_retired_homes(executor_home, homes)
}

pub fn record_retired_home_progress(
    executor_home: &Path,
    path: &Path,
    bytes_freed: u64,
    reclaimed_at_unix_ms: Option<u64>,
    stopped_at: Option<&Path>,
) -> Result<(), String> {
    let mut homes = read_retired_homes(executor_home)?;
    let Some(entry) = homes.iter_mut().find(|entry| entry.path == path) else {
        return Ok(());
    };
    if reclaimed_at_unix_ms.is_some() {
        entry.reclaimed_at_unix_ms = reclaimed_at_unix_ms;
        entry.stopped_at = None;
    } else {
        entry.stopped_at = stopped_at.map(Path::to_path_buf);
    }
    entry.bytes_freed = Some(entry.bytes_freed.unwrap_or(0).saturating_add(bytes_freed));
    write_retired_homes(executor_home, homes)
}

pub const PENDING_LEGACY_HOMES_FILE: &str = "legacy-executor-homes-pending.json";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct PendingLegacyHome {
    pub path: PathBuf,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supervisor: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PendingLegacyHomesRecord {
    #[serde(default)]
    homes: Vec<PendingLegacyHome>,
}

pub fn read_pending_legacy_homes(executor_home: &Path) -> Result<Vec<PendingLegacyHome>, String> {
    let path = executor_home.join(PENDING_LEGACY_HOMES_FILE);
    match std::fs::read(&path) {
        Ok(bytes) => serde_json::from_slice::<PendingLegacyHomesRecord>(&bytes)
            .map(|record| record.homes)
            .map_err(|error| format!("parse {}: {error}", path.display())),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(error) => Err(format!("read {}: {error}", path.display())),
    }
}

pub fn write_pending_legacy_homes(
    executor_home: &Path,
    homes: &[PendingLegacyHome],
) -> Result<(), String> {
    let path = executor_home.join(PENDING_LEGACY_HOMES_FILE);
    if homes.is_empty() {
        return match std::fs::remove_file(&path) {
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
                Err(format!("remove {}: {error}", path.display()))
            }
            _ => Ok(()),
        };
    }
    let partial = executor_home.join(format!("{PENDING_LEGACY_HOMES_FILE}.partial"));
    let bytes = serde_json::to_vec_pretty(&PendingLegacyHomesRecord {
        homes: homes.to_vec(),
    })
    .map_err(|error| format!("encode pending legacy homes: {error}"))?;
    std::fs::create_dir_all(executor_home)
        .map_err(|error| format!("create {}: {error}", executor_home.display()))?;
    std::fs::write(&partial, bytes)
        .and_then(|()| std::fs::rename(&partial, &path))
        .map_err(|error| {
            let _ = std::fs::remove_file(&partial);
            format!("write {}: {error}", path.display())
        })
}

pub fn home_holds_runner_state(home: &Path) -> bool {
    if home.join("orch.lock").exists() || home.join("runner.lock").exists() {
        return true;
    }
    std::fs::read_dir(home).is_ok_and(|entries| {
        entries
            .flatten()
            .any(|entry| entry.file_name().to_string_lossy().starts_with("cairn.db"))
    })
}

pub fn validate_retired_home(
    candidate: &Path,
    current_home: &Path,
    host_home: &Path,
) -> Result<(), String> {
    if !candidate.is_absolute() {
        return Err("the path is not absolute".into());
    }
    let metadata = std::fs::symlink_metadata(candidate)
        .map_err(|error| format!("it cannot be read: {error}"))?;
    if metadata.file_type().is_symlink() {
        return Err("it is a symbolic link".into());
    }
    if !metadata.is_dir() {
        return Err("it is not a directory".into());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        // SAFETY: geteuid() is infallible and has no preconditions.
        let uid = unsafe { libc::geteuid() };
        if metadata.uid() != uid {
            return Err(format!(
                "it is owned by uid {}, not this user ({uid})",
                metadata.uid()
            ));
        }
    }
    let canonical =
        |path: &Path| std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    let candidate = canonical(candidate);
    let current = canonical(current_home);
    let host = canonical(host_home);
    if current.starts_with(&candidate) {
        return Err("it is the current executor home or contains it".into());
    }
    if candidate.starts_with(&current) {
        return Err("it lies inside the current executor home".into());
    }
    if host.starts_with(&candidate) {
        return Err("it is the user's home directory or contains it".into());
    }
    let has_slots = match std::fs::symlink_metadata(candidate.join("build-slots")) {
        Ok(slots) if slots.file_type().is_symlink() => {
            return Err("its build-slots is a symbolic link".into())
        }
        Ok(slots) if !slots.is_dir() => return Err("its build-slots is not a directory".into()),
        Ok(_) => true,
        Err(_) => false,
    };
    let has_marks = std::fs::read_dir(&candidate).is_ok_and(|entries| {
        entries.flatten().any(|entry| {
            let name = entry.file_name();
            let name = name.to_string_lossy();
            name.starts_with(PRE_INVERSION_OWNER_FILE_PREFIX) || name == RETIRED_HOME_MARKER
        })
    });
    if !has_slots && !has_marks {
        return Err("it has no build-slots directory or executor owner record".into());
    }
    Ok(())
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct LegacyRetirementReport {
    #[serde(default)]
    pub supervisors: Vec<RetiredSupervisor>,
    #[serde(default)]
    pub homes: Vec<LegacyHomeOutcome>,
    #[serde(default)]
    pub reaped: Vec<ReapedProcess>,
    #[serde(default)]
    pub survivors: Vec<ReapedProcess>,
    #[serde(default)]
    pub refused: Vec<RefusedHome>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub failures: Vec<RefusedHome>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct RetiredSupervisor {
    pub identity: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub location: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub program: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pid: Option<u32>,
    pub outcome: SupervisorOutcome,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum SupervisorOutcome {
    Stopped,
    NotRunning,
    Survived,
    EvictionFailed,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct LegacyHomeOutcome {
    pub path: String,
    pub generation: GenerationRelease,
    pub runner_state: bool,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(
    rename_all = "camelCase",
    rename_all_fields = "camelCase",
    tag = "state"
)]
pub enum GenerationRelease {
    Released,
    StillHeld { pid: Option<u32> },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ReapedProcess {
    pub pid: u32,
    pub start_token: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command: Option<String>,
    pub source: ReapSource,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum ReapSource {
    Supervisor,
    GenerationHolder,
    OwnerRecord,
    Recorded,
    TreeScan,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct RefusedHome {
    pub path: String,
    pub reason: String,
}

impl LegacyRetirementReport {
    pub fn is_empty(&self) -> bool {
        self.supervisors.is_empty()
            && self.homes.is_empty()
            && self.reaped.is_empty()
            && self.survivors.is_empty()
            && self.refused.is_empty()
            && self.failures.is_empty()
    }

    pub fn is_complete(&self) -> bool {
        self.supervisors.iter().all(|supervisor| {
            matches!(
                supervisor.outcome,
                SupervisorOutcome::Stopped | SupervisorOutcome::NotRunning
            )
        }) && self
            .homes
            .iter()
            .all(|home| home.generation == GenerationRelease::Released)
            && self.failures.is_empty()
    }

    pub fn still_held(&self) -> Option<(&str, Option<u32>)> {
        self.homes.iter().find_map(|home| match home.generation {
            GenerationRelease::StillHeld { pid } => Some((home.path.as_str(), pid)),
            GenerationRelease::Released => None,
        })
    }

    pub fn summary_lines(&self) -> Vec<String> {
        if self.is_empty() {
            return vec!["nothing found: no pre-inversion supervisor or executor home".into()];
        }
        let mut lines = Vec::new();
        for supervisor in &self.supervisors {
            let outcome = match supervisor.outcome {
                SupervisorOutcome::Stopped => "stopped and removed",
                SupervisorOutcome::NotRunning => "was not running; removed",
                SupervisorOutcome::Survived => "STILL RUNNING after its registration was removed",
                SupervisorOutcome::EvictionFailed => "could not be removed",
            };
            let error = supervisor
                .error
                .as_deref()
                .map(|error| format!(" ({error})"))
                .unwrap_or_default();
            let pid = supervisor
                .pid
                .map(|pid| format!(" (pid {pid})"))
                .unwrap_or_default();
            let program = supervisor
                .program
                .as_deref()
                .map(|program| format!(" running {program}"))
                .unwrap_or_default();
            lines.push(format!(
                "supervisor {}{pid}{program}: {outcome}{error}",
                supervisor.identity
            ));
        }
        for home in &self.homes {
            let generation = match home.generation {
                GenerationRelease::Released => "generation released".to_string(),
                GenerationRelease::StillHeld { pid: Some(pid) } => {
                    format!("generation STILL HELD by pid {pid}")
                }
                GenerationRelease::StillHeld { pid: None } => {
                    "generation STILL HELD (pid unrecorded)".to_string()
                }
            };
            let state = if home.runner_state {
                "; holds runner state, which is kept"
            } else {
                ""
            };
            lines.push(format!("home {}: {generation}{state}", home.path));
        }
        let describe = |process: &ReapedProcess| {
            let source = match process.source {
                ReapSource::Supervisor => "supervisor",
                ReapSource::GenerationHolder => "generation holder",
                ReapSource::OwnerRecord => "owner record",
                ReapSource::Recorded => "recorded workload",
                ReapSource::TreeScan => "tree scan",
            };
            match &process.command {
                Some(command) => format!("pid {} {command} ({source})", process.pid),
                None => format!("pid {} ({source})", process.pid),
            }
        };
        if !self.reaped.is_empty() {
            lines.push(format!(
                "reaped {}: {}",
                self.reaped.len(),
                self.reaped
                    .iter()
                    .map(describe)
                    .collect::<Vec<_>>()
                    .join(", ")
            ));
        }
        if !self.survivors.is_empty() {
            lines.push(format!(
                "survived signalling {}: {}",
                self.survivors.len(),
                self.survivors
                    .iter()
                    .map(describe)
                    .collect::<Vec<_>>()
                    .join(", ")
            ));
        }
        for refused in &self.refused {
            lines.push(format!("left alone {}: {}", refused.path, refused.reason));
        }
        for failure in &self.failures {
            lines.push(format!(
                "could not retire {}: {}; retried at the next runner start",
                failure.path, failure.reason
            ));
        }
        lines
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn executor_marks(home: &Path) {
        std::fs::create_dir_all(home.join("build-slots")).unwrap();
    }

    #[test]
    fn a_retirement_run_twice_never_duplicates_or_forgets_a_reclaim() {
        let current = tempfile::tempdir().unwrap();
        let entry = RetiredExecutorHome {
            path: "/home/bleu/.cairn-executor".into(),
            retired_at_unix_ms: 1,
            supervisor: Some("cairn-runner.service".into()),
            runner_state: false,
            reclaimed_at_unix_ms: None,
            bytes_freed: None,
            stopped_at: None,
        };
        record_retired_homes(current.path(), std::slice::from_ref(&entry)).unwrap();
        let stopped = std::path::Path::new("/home/bleu/.cairn-executor/build-slots/cairn");
        record_retired_home_progress(current.path(), &entry.path, 200, None, Some(stopped))
            .unwrap();
        assert_eq!(
            read_retired_homes(current.path()).unwrap()[0]
                .stopped_at
                .as_deref(),
            Some(stopped)
        );
        record_retired_home_progress(current.path(), &entry.path, 24, Some(9), None).unwrap();
        assert_eq!(
            read_retired_homes(current.path()).unwrap()[0].stopped_at,
            None
        );
        record_retired_homes(
            current.path(),
            &[RetiredExecutorHome {
                retired_at_unix_ms: 5,
                ..entry.clone()
            }],
        )
        .unwrap();
        let homes = read_retired_homes(current.path()).unwrap();
        assert_eq!(homes.len(), 1);
        assert_eq!(homes[0].retired_at_unix_ms, 1);
        assert_eq!(homes[0].reclaimed_at_unix_ms, Some(9));
        assert_eq!(homes[0].bytes_freed, Some(224));
    }

    #[test]
    fn the_validator_refuses_everything_but_a_separate_executor_home() {
        let host = tempfile::tempdir().unwrap();
        let current = host.path().join(".cairn-exec");
        let legacy = host.path().join(".cairn-executor");
        executor_marks(&current);
        executor_marks(&legacy);

        validate_retired_home(&legacy, &current, host.path()).expect("a separate legacy home");

        let refusal = |path: &Path| validate_retired_home(path, &current, host.path()).unwrap_err();
        refusal(&current);
        refusal(host.path());
        let nested = current.join("old");
        executor_marks(&nested);
        refusal(&nested);
        refusal(Path::new("relative/home"));

        let unmarked = host.path().join("photos");
        std::fs::create_dir_all(&unmarked).unwrap();
        refusal(&unmarked);

        #[cfg(unix)]
        {
            let link = host.path().join("link");
            std::os::unix::fs::symlink(&legacy, &link).unwrap();
            refusal(&link);
        }

        #[cfg(unix)]
        {
            let outside = host.path().join("unrelated");
            std::fs::create_dir_all(&outside).unwrap();
            let linked = host.path().join("linked-slots");
            std::fs::create_dir_all(&linked).unwrap();
            std::os::unix::fs::symlink(&outside, linked.join("build-slots")).unwrap();
            refusal(&linked);
        }

        let marked = host.path().join("marked");
        std::fs::create_dir_all(&marked).unwrap();
        write_retired_home_marker(&marked, &current).unwrap();
        validate_retired_home(&marked, &current, host.path()).expect("the marker marks it");

        let owner_only = host.path().join("owner-only");
        std::fs::create_dir_all(&owner_only).unwrap();
        std::fs::write(owner_only.join(".cairn-executor-owner-bbs"), "n 1 2").unwrap();
        validate_retired_home(&owner_only, &current, host.path())
            .expect("an owner record marks it");
    }

    #[test]
    fn the_users_home_is_never_a_retired_home_even_when_the_current_home_is_elsewhere() {
        let host = tempfile::tempdir().unwrap();
        let elsewhere = tempfile::tempdir().unwrap();
        executor_marks(host.path());
        validate_retired_home(host.path(), elsewhere.path(), host.path()).unwrap_err();
    }

    #[test]
    fn runner_state_is_a_database_or_a_single_owner_lock() {
        let home = tempfile::tempdir().unwrap();
        assert!(!home_holds_runner_state(home.path()));
        std::fs::write(home.path().join("cairn.db-wal"), "").unwrap();
        assert!(home_holds_runner_state(home.path()));
        let other = tempfile::tempdir().unwrap();
        std::fs::write(other.path().join("runner.lock"), "").unwrap();
        assert!(home_holds_runner_state(other.path()));
    }

    #[test]
    fn a_report_is_complete_only_when_every_generation_is_released() {
        let mut report = LegacyRetirementReport::default();
        assert!(report.is_empty() && report.is_complete());
        report.homes.push(LegacyHomeOutcome {
            path: "/home/bleu/.cairn-executor".into(),
            generation: GenerationRelease::StillHeld { pid: Some(41) },
            runner_state: false,
        });
        assert!(!report.is_complete());
        assert_eq!(
            report.still_held(),
            Some(("/home/bleu/.cairn-executor", Some(41)))
        );
        let failed = LegacyRetirementReport {
            failures: vec![RefusedHome {
                path: "/home/bleu/.cairn-executor".into(),
                reason: "No space left on device".into(),
            }],
            ..LegacyRetirementReport::default()
        };
        assert!(
            !failed.is_complete(),
            "a home that could not be handed over is not retired"
        );
        assert!(!failed.is_empty());
        let json = serde_json::to_string(&report).unwrap();
        assert!(
            json.contains(r#""generation":{"state":"stillHeld","pid":41}"#),
            "{json}"
        );
        assert_eq!(
            serde_json::from_str::<LegacyRetirementReport>(&json).unwrap(),
            report
        );
    }
}
