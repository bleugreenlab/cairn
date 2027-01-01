use crate::callback::types::McpCallbackRequest;
use crate::orchestrator::Orchestrator;
use cairn_common::executor_protocol::CellRequest;
use cairn_core_base::merge_requests::snapshot::short_commit;

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SnapshotAttribution {
    #[doc(hidden)]
    pub ran_commit: String,
    #[doc(hidden)]
    pub branch: String,
    #[doc(hidden)]
    pub current_commit: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[doc(hidden)]
    pub requested_commit: Option<String>,
}

impl SnapshotAttribution {
    pub(crate) fn line(&self) -> String {
        let ran_commit = short_commit(&self.ran_commit);
        let ran = match self.requested_commit.as_deref() {
            Some(requested) => format!(
                "Ran against {ran_commit}, which the cell's checkout carried instead of the requested {}",
                short_commit(requested)
            ),
            None => format!("Ran against {ran_commit}"),
        };
        match self.current_commit.as_deref() {
            Some(current) if current == self.ran_commit => format!("{ran}."),
            Some(current) if Some(current) == self.requested_commit.as_deref() => {
                format!("{ran}, the head of the branch `{}`.", self.branch)
            }
            Some(current) => {
                format!(
                    "{ran}; the branch `{}` is now at {}.",
                    self.branch,
                    short_commit(current)
                )
            }
            None => format!("{ran}. The branch head at settlement could not be resolved."),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PlacedOn {
    pub executor_id: String,
    pub name: String,
}

impl PlacedOn {
    pub(crate) fn colocated(&self) -> bool {
        self.executor_id == cairn_config::fleet::COLOCATED_EXECUTOR_ID
    }
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub(crate) struct PersistedResolution {
    pub(crate) project_id: String,
    pub(crate) repository_path: std::path::PathBuf,
    pub(crate) object_repository_path: std::path::PathBuf,
    pub(crate) rev: String,
    pub(crate) commit_id: String,
    pub(crate) default_commit_id: String,
    pub(crate) default_branch: String,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct GrantedAttempt {
    pub(crate) attempt_id: String,
    pub(crate) executor_id: String,
    pub(crate) base_commit: String,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct PersistedSettlement {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) grant: Option<GrantedAttempt>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[doc(hidden)]
    pub compile_coordinates: Option<super::super::branch::RunCompileCoordinates>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[doc(hidden)]
    pub compile_attempt: Option<String>,
    #[serde(default)]
    pub granted_ms: Option<i64>,
    pub request: McpCallbackRequest,
    #[serde(default)]
    pub(crate) commit_msg: Option<String>,
    #[serde(default)]
    #[doc(hidden)]
    pub verdict_only: bool,
    #[serde(default)]
    pub(crate) revision_label: Option<String>,
    #[serde(default)]
    pub(crate) resolution: Option<PersistedResolution>,
    #[serde(default)]
    #[doc(hidden)]
    pub snapshot_attribution: Option<SnapshotAttribution>,
    #[serde(default)]
    pub(crate) store_lock: Option<std::path::PathBuf>,
    #[serde(default)]
    pub routed_request: Option<CellRequest>,
    pub(crate) cwd: String,
    pub(crate) tool_use_id: String,
    #[serde(default)]
    pub(crate) cd_advisory: String,
    #[serde(default)]
    pub(crate) node_scratch_id: Option<String>,
    #[serde(default)]
    pub(crate) scratch_affinity: Option<String>,
    #[serde(default)]
    pub(crate) default_clear_notice: Option<String>,
    #[serde(default)]
    pub(crate) machine_notes: Vec<(usize, String)>,
    #[serde(default)]
    #[doc(hidden)]
    pub detached: bool,
    #[serde(default)]
    pub placed_on: Option<PlacedOn>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[doc(hidden)]
    pub unfenced: Option<cairn_fleet::unfenced::UnfencedMachine>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub late_cancel: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[doc(hidden)]
    pub cancelled: Option<DurableCancel>,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct DurableCancel {
    pub by: String,
    pub at_ms: i64,
}

impl DurableCancel {
    #[doc(hidden)]
    pub fn now(by: &str) -> Self {
        Self {
            by: by.to_owned(),
            at_ms: chrono::Utc::now().timestamp_millis(),
        }
    }

    pub(crate) fn detail(&self, commits: bool, before_placement: bool) -> String {
        let at = chrono::DateTime::from_timestamp_millis(self.at_ms)
            .map(|time| time.format("%H:%M UTC").to_string())
            .unwrap_or_else(|| "an unknown time".to_owned());
        let placement = if before_placement {
            " before placement"
        } else {
            ""
        };
        let discarded = if commits {
            "; its commit was discarded"
        } else {
            ""
        };
        format!("cancelled by {}{placement} at {at}{discarded}.", self.by)
    }
}

impl PersistedSettlement {
    #[cfg(any(test, feature = "test-utils"))]
    pub fn for_test(
        commit_msg: Option<&str>,
        routed_request: Option<CellRequest>,
        placed_on: Option<PlacedOn>,
    ) -> Self {
        Self {
            request: McpCallbackRequest {
                cwd: "/tmp".into(),
                run_id: Some("run-1".into()),
                tool: "run".into(),
                payload: serde_json::json!({"commands": []}),
                ..Default::default()
            },
            grant: None,
            granted_ms: None,
            compile_coordinates: None,
            compile_attempt: None,
            commit_msg: commit_msg.map(str::to_string),
            verdict_only: false,
            revision_label: None,
            resolution: None,
            snapshot_attribution: None,
            store_lock: None,
            routed_request,
            cwd: "/tmp".into(),
            tool_use_id: "tool-1".into(),
            cd_advisory: String::new(),
            node_scratch_id: None,
            scratch_affinity: None,
            default_clear_notice: None,
            machine_notes: Vec::new(),
            detached: false,
            placed_on,
            unfenced: None,
            late_cancel: None,
            cancelled: None,
        }
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn publishing_to_for_test(
        mut self,
        project_id: &str,
        repository: &std::path::Path,
        store: &std::path::Path,
        rev: &str,
        commit_id: &str,
    ) -> Self {
        self.resolution = Some(PersistedResolution {
            project_id: project_id.into(),
            repository_path: store.to_path_buf(),
            object_repository_path: repository.to_path_buf(),
            rev: rev.into(),
            commit_id: commit_id.into(),
            default_commit_id: commit_id.into(),
            default_branch: "main".into(),
        });
        self.store_lock = Some(store.to_path_buf());
        self
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn set_callback_for_test(&mut self, request: &McpCallbackRequest) {
        self.request = request.clone();
        self.cwd = request.cwd.clone();
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn bound_commit_for_test(&self) -> Option<&str> {
        self.resolution
            .as_ref()
            .map(|resolved| resolved.commit_id.as_str())
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn grant_for_test(&mut self, attempt: Option<(&str, &str, &str)>) {
        self.grant = attempt.map(|(attempt_id, executor_id, base_commit)| GrantedAttempt {
            attempt_id: attempt_id.into(),
            executor_id: executor_id.into(),
            base_commit: base_commit.into(),
        });
    }

    #[doc(hidden)]
    pub fn commits(&self) -> bool {
        self.commit_msg.is_some()
    }

    pub(crate) fn routed_request(&self) -> Option<&CellRequest> {
        self.routed_request.as_ref()
    }
}

pub const RUN_NOT_EXECUTED: &str = "This run could not execute";
pub const RUN_NOT_PUBLISHED: &str =
    "This run's commands ran but their changes could not be published";
pub const RUN_OUTCOME_UNKNOWN: &str = "This run's outcome is unknown";
pub const RUN_CANCELLED: &str = "Run cancelled";

// WHY: action runs classify failures by these openings, so reword the constants
// above, never a literal at a use site, or a failed run reads as a success.
pub(crate) const RUN_FAILURE_OPENINGS: &[&str] = &[
    RUN_NOT_EXECUTED,
    RUN_OUTCOME_UNKNOWN,
    RUN_NOT_PUBLISHED,
    RUN_CANCELLED,
];

pub fn envelope_reports_run_failure(text: &str) -> bool {
    RUN_FAILURE_OPENINGS
        .iter()
        .any(|opening| text.starts_with(opening))
}

#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum CommitLanding {
    #[default]
    NotLanded,
    Landed(String),
    Unknown,
}

impl CommitLanding {
    pub(crate) fn is_not_landed(&self) -> bool {
        *self == Self::NotLanded
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BatchResidence {
    Home,
    Detached,
}

pub struct RunBatchSettlement {
    pub compile_coordinates: Option<super::super::branch::RunCompileCoordinates>,
    pub compile_attempt: Option<String>,
    pub cited: Option<crate::standing_grants::Cited>,
    pub request: McpCallbackRequest,
    pub run_context: Option<cairn_core_base::run_context::RunContext>,
    pub commit_msg: Option<String>,
    pub verdict_only: bool,
    pub revision_label: Option<String>,
    pub logical_resolution: Option<super::super::branch::BranchResolution>,
    pub snapshot_attribution: std::sync::Arc<std::sync::Mutex<Option<SnapshotAttribution>>>,
    pub store_lock: Option<std::path::PathBuf>,
    pub routed_request: Option<CellRequest>,
    pub cwd: String,
    pub tool_use_id: String,
    pub cd_advisory: String,
    pub interpreter_tip: Option<&'static str>,
    pub vcs: Option<Box<dyn cairn_core_base::git::worktree_vcs::WorktreeVcs>>,
    pub status_before: Option<cairn_core_base::git::worktree_vcs::VcsSnapshot>,
    pub marker_escape: Option<String>,
    pub node_scratch: Option<crate::node_scratch::NodeScratch>,
    pub scratch_affinity: Option<String>,
    pub node_default: Option<cairn_fleet::placement_default::PlacementDefault>,
    pub default_clear_notice: Option<String>,
    pub machine_notes: Vec<(usize, String)>,
    pub prior_publication: Option<PriorPublication>,
    pub item_count: usize,
}

pub struct PriorPublication {
    pub(crate) request_id: String,
    pub(crate) since_ms: i64,
}

impl RunBatchSettlement {
    pub fn apply_compile_binding(&mut self, control: &super::BatchControl) {
        let bound = control.persisted();
        self.compile_attempt = bound
            .as_ref()
            .and_then(|record| record.compile_attempt.clone());
        self.compile_coordinates = bound.and_then(|record| record.compile_coordinates);
    }

    pub fn persist(&self, residence: BatchResidence) -> PersistedSettlement {
        PersistedSettlement {
            grant: None,
            granted_ms: None,
            compile_coordinates: self.compile_coordinates.clone(),
            compile_attempt: self.compile_attempt.clone(),
            request: self.request.clone(),
            commit_msg: self.commit_msg.clone(),
            verdict_only: self.verdict_only,
            snapshot_attribution: self.snapshot_attribution.lock().unwrap().clone(),
            revision_label: self.revision_label.clone(),
            resolution: self
                .logical_resolution
                .as_ref()
                .map(|resolution| PersistedResolution {
                    project_id: resolution.project_id.clone(),
                    repository_path: resolution.repository_path.clone(),
                    object_repository_path: resolution.object_repository_path.clone(),
                    rev: resolution.rev.clone(),
                    commit_id: resolution.commit_id.clone(),
                    default_commit_id: resolution.default_commit_id.clone(),
                    default_branch: resolution.default_branch.clone(),
                }),
            store_lock: self.store_lock.clone(),
            routed_request: self.routed_request.clone().map(|mut request| {
                request.env.clear();
                request
            }),
            cwd: self.cwd.clone(),
            tool_use_id: self.tool_use_id.clone(),
            cd_advisory: self.cd_advisory.clone(),
            node_scratch_id: self.node_scratch.as_ref().map(|scratch| scratch.id.clone()),
            scratch_affinity: self.scratch_affinity.clone(),
            default_clear_notice: self.default_clear_notice.clone(),
            machine_notes: self.machine_notes.clone(),
            detached: residence == BatchResidence::Detached,
            placed_on: None,
            unfenced: None,
            late_cancel: None,
            cancelled: None,
        }
    }

    pub(crate) async fn reconstruct(
        orch: &Orchestrator,
        request_id: &str,
        persisted: &PersistedSettlement,
        started_ms: i64,
    ) -> (Self, BatchResidence) {
        let run_context =
            cairn_core_base::run_context::lookup_run_routed(&orch.db, &persisted.request)
                .await
                .ok()
                .map(|(context, _)| context);
        let node_scratch = match persisted.node_scratch_id.as_deref() {
            Some(id) => crate::node_scratch::owner::load(&orch.db.local, id)
                .await
                .ok()
                .flatten(),
            None => None,
        };
        let settlement = Self {
            // WHY: a persisted record carries no grant citation, so a batch settled
            // after a runner restart logs no grant uses.
            cited: None,
            compile_coordinates: persisted.compile_coordinates.clone(),
            compile_attempt: persisted.compile_attempt.clone(),
            request: persisted.request.clone(),
            run_context,
            commit_msg: persisted.commit_msg.clone(),
            verdict_only: persisted.verdict_only,
            snapshot_attribution: std::sync::Arc::new(std::sync::Mutex::new(
                persisted.snapshot_attribution.clone(),
            )),
            revision_label: persisted.revision_label.clone(),
            logical_resolution: persisted.resolution.as_ref().map(|resolution| {
                super::super::branch::BranchResolution {
                    project_id: resolution.project_id.clone(),
                    repository_path: resolution.repository_path.clone(),
                    object_repository_path: resolution.object_repository_path.clone(),
                    rev: resolution.rev.clone(),
                    commit_id: resolution.commit_id.clone(),
                    default_commit_id: resolution.default_commit_id.clone(),
                    default_branch: resolution.default_branch.clone(),
                }
            }),
            store_lock: persisted.store_lock.clone(),
            routed_request: persisted.routed_request.clone(),
            cwd: persisted.cwd.clone(),
            tool_use_id: persisted.tool_use_id.clone(),
            cd_advisory: persisted.cd_advisory.clone(),
            interpreter_tip: None,
            vcs: None,
            status_before: None,
            marker_escape: None,
            node_scratch,
            scratch_affinity: persisted.scratch_affinity.clone(),
            node_default: None,
            default_clear_notice: persisted.default_clear_notice.clone(),
            machine_notes: persisted.machine_notes.clone(),
            prior_publication: Some(PriorPublication {
                request_id: request_id.to_string(),
                since_ms: started_ms,
            }),
            item_count: 0,
        };
        let residence = if persisted.detached {
            BatchResidence::Detached
        } else {
            BatchResidence::Home
        };
        (settlement, residence)
    }

    pub(crate) fn discards_tracked_changes(&self, residence: BatchResidence) -> bool {
        self.verdict_only || (residence == BatchResidence::Detached && self.commit_msg.is_none())
    }
}
