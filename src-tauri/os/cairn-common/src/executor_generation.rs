use std::path::{Path, PathBuf};

use crate::executor_paths::{machine_authority_dir, ExecutorPaths};
use crate::executor_protocol::{ExecutorGenerationHolder, PersistentCellState};
use crate::kernel_lock::{read_lock_holder, try_lock_exclusive, unix_time_ms};

pub fn executor_generation_lock_path(cairn_home: &Path) -> PathBuf {
    machine_authority_dir(cairn_home).join("cairn-executor-generation.lock")
}

pub fn executor_generation_holder(
    cairn_home: &Path,
) -> Result<Option<ExecutorGenerationHolder>, String> {
    let path = executor_generation_lock_path(cairn_home);
    let file = match std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)
    {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => {
            return Err(format!(
                "open executor generation authority {}: {error}",
                path.display()
            ))
        }
    };
    match try_lock_exclusive(&file) {
        Ok(true) => Ok(None),
        Ok(false) => {
            let record = read_lock_holder(&path);
            Ok(Some(ExecutorGenerationHolder {
                pid: record.map(|record| record.pid),
                recorded_ago_ms: record
                    .map(|record| unix_time_ms().saturating_sub(record.acquired_at_unix_ms)),
            }))
        }
        Err(error) => Err(format!("lock {}: {error}", path.display())),
    }
}

pub const CELL_STATE_FILE_NAME: &str = "cairn-build-slot-state.json";
pub const CELL_LOCK_FILE_NAME: &str = "cairn-build-slot.lock";

pub fn cell_authority_dirs(paths: &ExecutorPaths) -> Vec<PathBuf> {
    paths
        .cell_authority_roots()
        .into_iter()
        .filter_map(|root| std::fs::read_dir(root).ok())
        .flat_map(|entries| entries.flatten().map(|entry| entry.path()))
        .filter(|path| path.is_dir())
        .collect()
}

pub fn held_cell_authorities(paths: &ExecutorPaths) -> Vec<PathBuf> {
    cell_authority_dirs(paths)
        .into_iter()
        .filter(|authority| {
            std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(authority.join(CELL_LOCK_FILE_NAME))
                .ok()
                .is_some_and(|file| matches!(try_lock_exclusive(&file), Ok(false)))
        })
        .collect()
}

pub fn persistent_cell_state_record(state: &PersistentCellState) -> impl serde::Serialize + '_ {
    #[derive(serde::Serialize)]
    #[serde(rename_all = "camelCase")]
    struct Record<'a> {
        #[serde(flatten)]
        state: &'a PersistentCellState,
        sealed_commit_provenance: bool,
    }
    Record {
        state,
        sealed_commit_provenance: true,
    }
}

pub fn decode_persistent_cell_state(bytes: &[u8]) -> Result<PersistentCellState, String> {
    let mut value: serde_json::Value = serde_json::from_slice(bytes)
        .map_err(|error| format!("unparseable persistent slot state: {error}"))?;
    let lifecycle = value
        .get("lifecycle")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| "persistent slot lifecycle is missing or not a string".to_string())?;
    let migrated = match lifecycle {
        "provisioning" | "recovering" | "materializing" => "materializing",
        "idle" | "queued" | "awaitingReclaim" | "releasing" => "idle",
        "running" | "active" => "active",
        "retired" | "deleting" => "deleting",
        "quarantined" => "quarantined",
        other => return Err(format!("unknown persistent slot lifecycle: {other:?}")),
    };
    value["lifecycle"] = serde_json::Value::String(migrated.into());
    if value
        .get("sealedCommitProvenance")
        .and_then(serde_json::Value::as_bool)
        != Some(true)
    {
        value["lastSealedCommit"] = serde_json::Value::Null;
    }
    let mut state: PersistentCellState = serde_json::from_value(value)
        .map_err(|error| format!("invalid persistent slot state: {error}"))?;
    for process in state.occupancy.processes.values_mut() {
        if let Some(spec) = &mut process.spec {
            *spec = spec.as_recorded();
        }
    }
    Ok(state)
}

#[derive(Debug)]
pub enum CellStateRead {
    Absent,
    Unreadable(String),
    Recorded(Box<PersistentCellState>),
}

pub fn read_cell_state(cell_authority: &Path) -> CellStateRead {
    match std::fs::read(cell_authority.join(CELL_STATE_FILE_NAME)) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => CellStateRead::Absent,
        Err(error) => CellStateRead::Unreadable(error.to_string()),
        Ok(bytes) => match decode_persistent_cell_state(&bytes) {
            Ok(state) => CellStateRead::Recorded(Box::new(state)),
            Err(error) => CellStateRead::Unreadable(error),
        },
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum WorkloadKind {
    Resident,
    Command,
    Draining,
}

impl WorkloadKind {
    pub fn label(self) -> &'static str {
        match self {
            Self::Resident => "resident",
            Self::Command => "command",
            Self::Draining => "draining command",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordedWorkloadProcess {
    pub pid: u32,
    pub start_token: String,
    pub leads_group: Option<u32>,
    pub kind: WorkloadKind,
    pub cell_authority: PathBuf,
    pub cell_epoch: u64,
    pub group_anchors: Vec<crate::process_identity::ProcessAnchor>,
}

pub fn cell_workload(
    cell_authority: &Path,
    state: &PersistentCellState,
) -> Vec<RecordedWorkloadProcess> {
    use crate::executor_protocol::ResidentProcessStatus;
    let process =
        |pid: u32, start_token: &str, leads_group: Option<u32>, kind| RecordedWorkloadProcess {
            pid,
            start_token: start_token.to_owned(),
            leads_group,
            kind,
            cell_authority: cell_authority.to_path_buf(),
            cell_epoch: state.cell_epoch,
            group_anchors: Vec::new(),
        };
    let occupancy = &state.occupancy;
    let mut workload = Vec::new();
    for resident in occupancy.processes.values() {
        if let ResidentProcessStatus::Running {
            ownership: Some(ownership),
            ..
        } = &resident.status
        {
            workload.push(process(
                ownership.pid,
                &ownership.start_token,
                (ownership.process_group_id == ownership.pid).then_some(ownership.pid),
                WorkloadKind::Resident,
            ));
        }
    }
    let batches = [
        (occupancy.command_ownership.as_ref(), WorkloadKind::Command),
        (
            occupancy
                .draining
                .as_ref()
                .map(|draining| &draining.ownership),
            WorkloadKind::Draining,
        ),
    ];
    for (batch, kind) in batches {
        for identity in batch
            .into_iter()
            .flat_map(|batch| &batch.items)
            .flat_map(|item| &item.attempts)
            .flat_map(|attempt| &attempt.processes)
            .filter(|identity| !identity.is_prior_epoch_survivor_evidence())
        {
            let leads_group = identity
                .process_group_id
                .or(identity.session_id)
                .filter(|group| *group == identity.pid);
            workload.push(process(
                identity.pid,
                &identity.start_token,
                leads_group,
                kind,
            ));
        }
    }
    workload
}

#[derive(Debug, Default)]
pub struct RecordedWorkload {
    pub processes: Vec<RecordedWorkloadProcess>,
    pub unreadable: Vec<(PathBuf, String)>,
}

pub fn recorded_workload(paths: &ExecutorPaths) -> RecordedWorkload {
    let mut workload = RecordedWorkload::default();
    for authority in cell_authority_dirs(paths) {
        match read_cell_state(&authority) {
            CellStateRead::Absent => {}
            CellStateRead::Unreadable(error) => workload.unreadable.push((authority, error)),
            CellStateRead::Recorded(state) => {
                workload.processes.extend(cell_workload(&authority, &state))
            }
        }
    }
    workload
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture(lifecycle: &str) -> serde_json::Value {
        let identity = |pid: u32, session: Option<u32>, token: &str| {
            let mut identity = serde_json::json!({
                "pid": pid,
                "startToken": token,
                "launchNonce": format!("nonce-{pid}"),
                "observedAtUnixMs": 5,
                "parent": {"kind": "leader"},
            });
            if let Some(session) = session {
                identity["processGroupId"] = session.into();
                identity["sessionId"] = session.into();
            }
            identity
        };
        let batch = |members: Vec<serde_json::Value>| {
            serde_json::json!({
                "executorId": "exec",
                "cellId": "slot-3",
                "requestId": "request",
                "attemptId": "attempt",
                "batchLaunchNonce": "batch",
                "launchedAtUnixMs": 4,
                "items": [{
                    "itemIndex": 0,
                    "streamId": "stream",
                    "attempts": [{
                        "attemptIndex": 0,
                        "state": "running",
                        "launchNonce": "attempt-nonce",
                        "launchedAtUnixMs": 4,
                        "processes": members,
                    }],
                }],
            })
        };
        serde_json::json!({
            "executorId": "exec",
            "projectId": "project",
            "slotId": "slot-3",
            "path": "/cells/slot-3",
            "repository": "/repo",
            "lifecycle": lifecycle,
            "cellEpoch": 9,
            "lastSealedCommit": null,
            "lastUsedUnixMs": 1,
            "occupancy": {
                "commandOwnership": batch(vec![
                    identity(500, Some(500), "500:1"),
                    identity(501, None, "501:1"),
                ]),
                "draining": {
                    "cellEpoch": 8,
                    "releasedAtUnixMs": 3,
                    "ownership": batch(vec![identity(600, Some(600), "600:1")]),
                },
                "processes": {
                    "shell": {
                        "generation": 1,
                        "kind": {"kind": "terminal", "slug": "dev"},
                        "status": {
                            "status": "running",
                            "startedAtUnixMs": 2,
                            "processGroupId": 400,
                            "ownership": {
                                "pid": 400,
                                "processGroupId": 400,
                                "launchNonce": "terminal",
                                "startToken": "400:1",
                                "launchedAtUnixMs": 2,
                            },
                        },
                    },
                    "legacy": {
                        "generation": 1,
                        "kind": {"kind": "terminal", "slug": "old"},
                        "status": {
                            "status": "running",
                            "startedAtUnixMs": 2,
                            "processGroupId": 401,
                        },
                    },
                },
            },
        })
    }

    fn home_with(state: &serde_json::Value) -> (tempfile::TempDir, PathBuf) {
        let home = tempfile::tempdir().unwrap();
        let authority = home
            .path()
            .join("build-slots")
            .join("project")
            .join(".authority")
            .join("slot-3");
        std::fs::create_dir_all(&authority).unwrap();
        std::fs::write(
            authority.join(CELL_STATE_FILE_NAME),
            serde_json::to_vec(state).unwrap(),
        )
        .unwrap();
        (home, authority)
    }

    #[test]
    fn the_recorded_workload_is_every_verifiable_identity_in_the_cell() {
        let (home, authority) = home_with(&fixture("active"));
        let workload = recorded_workload(&ExecutorPaths::new(home.path()));
        assert!(workload.unreadable.is_empty(), "{:?}", workload.unreadable);
        let mut found: Vec<_> = workload
            .processes
            .iter()
            .map(|process| (process.pid, process.leads_group, process.kind))
            .collect();
        found.sort_by_key(|(pid, ..)| *pid);
        assert_eq!(
            found,
            vec![
                (400, Some(400), WorkloadKind::Resident),
                (500, Some(500), WorkloadKind::Command),
                (501, None, WorkloadKind::Command),
                (600, Some(600), WorkloadKind::Draining),
            ],
            "the resident with no recorded ownership names nothing verifiable"
        );
        assert!(workload
            .processes
            .iter()
            .all(|process| process.cell_authority == authority && process.cell_epoch == 9));
    }

    #[test]
    fn a_cell_an_older_executor_wrote_is_still_read() {
        let mut legacy = fixture("running");
        legacy["lastSealedCommit"] = "unpublished-residency-head".into();
        let bytes = serde_json::to_vec(&legacy).unwrap();
        let mut decoded = decode_persistent_cell_state(&bytes).unwrap();
        assert_eq!(decoded.last_sealed_commit, None);
        decoded.last_sealed_commit = Some("managed-base".into());
        let current = serde_json::to_vec(&persistent_cell_state_record(&decoded)).unwrap();
        assert_eq!(
            decode_persistent_cell_state(&current)
                .unwrap()
                .last_sealed_commit,
            decoded.last_sealed_commit
        );
        let (home, _) = home_with(&legacy);
        let workload = recorded_workload(&ExecutorPaths::new(home.path()));
        assert!(workload.unreadable.is_empty(), "{:?}", workload.unreadable);
        assert_eq!(workload.processes.len(), 4);
    }

    #[test]
    fn prior_epoch_survivor_evidence_is_not_workload() {
        let mut state = fixture("quarantined");
        state["occupancy"]["draining"]["ownership"]["items"][0]["attempts"][0]["processes"]
            .as_array_mut()
            .unwrap()
            .push(serde_json::json!({
                "pid": 700,
                "processGroupId": 700,
                "startToken": "700:1",
                "launchNonce": crate::executor_protocol::PRIOR_EPOCH_SURVIVOR_NONCE,
                "observedAtUnixMs": 5,
                "parent": {"kind": "leader"},
            }));
        let (home, _) = home_with(&state);
        let workload = recorded_workload(&ExecutorPaths::new(home.path()));
        assert!(workload.unreadable.is_empty(), "{:?}", workload.unreadable);
        let pids: Vec<_> = workload
            .processes
            .iter()
            .map(|process| process.pid)
            .collect();
        assert!(
            pids.contains(&600),
            "a drain identity recorded at launch is still workload: {pids:?}"
        );
        assert!(
            !pids.contains(&700),
            "tree-scan evidence must never be signalled: {pids:?}"
        );
    }

    #[test]
    fn an_undecodable_cell_is_reported_unknown_not_empty() {
        let (home, authority) = home_with(&fixture("active"));
        std::fs::write(authority.join(CELL_STATE_FILE_NAME), b"{\"lifecycle\":").unwrap();
        let workload = recorded_workload(&ExecutorPaths::new(home.path()));
        assert!(workload.processes.is_empty());
        assert_eq!(workload.unreadable.len(), 1);
        assert_eq!(workload.unreadable[0].0, authority);
    }
}
