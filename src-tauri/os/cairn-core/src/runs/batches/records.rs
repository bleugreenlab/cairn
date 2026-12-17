//! Values persisted by a parked, detached, or cancelled batch.

use crate::callback::types::McpCallbackRequest;
use crate::fleet::CellRequest;
use crate::orchestrator::Orchestrator;

/// The immutable input and the branch state observed when its result settled.
/// This is independent of any commit produced by the batch.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SnapshotAttribution {
    pub(crate) ran_commit: String,
    pub(crate) branch: String,
    pub(crate) current_commit: Option<String>,
}

impl SnapshotAttribution {
    pub(crate) fn line(&self) -> String {
        let mut line = format!("Ran against {}.", self.ran_commit);
        match self.current_commit.as_deref() {
            Some(current) if current != self.ran_commit => {
                line = format!(
                    "Ran against {}; the branch `{}` is now at {}.",
                    self.ran_commit, self.branch, current
                );
            }
            None => line.push_str(" The branch head at settlement could not be resolved."),
            _ => {}
        }
        line
    }
}

/// The machine a batch was placed on when its call suspended, named for the
/// texts a restart writes about it.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PlacedOn {
    pub executor_id: String,
    pub name: String,
}

impl PlacedOn {
    /// The colocated executor is reaped with the runner that started it
    /// (tenet 316), so a batch there cannot outlive a host restart.
    pub(crate) fn colocated(&self) -> bool {
        self.executor_id == crate::fleet::COLOCATED_EXECUTOR_ID
    }
}

/// A [`crate::runs::branch::BranchResolution`] as a durable row holds it.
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

/// The data half of a a live batch's settlement, written into the batch's durable
/// row when its call suspends or detaches.
///
/// A later runner process that adopts the batch's result rebuilds the
/// settlement from this and settles through the same settlement path a
/// live batch does, so an adopted commit lands through the same fence,
/// integration, store lock and check-on-write wave. What it cannot carry is
/// what only an ambient batch on the host uses (a live checkout's VCS handle
/// and its status before the batch), which no routed batch has.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct PersistedSettlement {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) compile_coordinates: Option<super::super::branch::RunCompileCoordinates>,
    /// Only the attempt bound to the recorded checkout may use it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) compile_attempt: Option<String>,
    /// Grant time, distinct from the durable row's filing time.
    #[serde(default)]
    pub granted_ms: Option<i64>,
    pub request: McpCallbackRequest,
    #[serde(default)]
    pub(crate) commit_msg: Option<String>,
    #[serde(default)]
    pub(crate) verdict_only: bool,
    #[serde(default)]
    pub(crate) revision_label: Option<String>,
    #[serde(default)]
    pub(crate) resolution: Option<PersistedResolution>,
    #[serde(default)]
    pub(crate) snapshot_attribution: Option<SnapshotAttribution>,
    #[serde(default)]
    pub(crate) store_lock: Option<std::path::PathBuf>,
    /// The placement template, its environment cleared: publication reads
    /// the request's identity and repository from it, never its environment.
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
    /// The batch was placed away from its job's residence.
    #[serde(default)]
    pub(crate) detached: bool,
    #[serde(default)]
    pub placed_on: Option<PlacedOn>,
    /// First cancel left unsent because this batch was already publishing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub late_cancel: Option<String>,
    /// The first principal's cancel sent to the batch's machine while its
    /// commands may still have been running. A later runner adopting that
    /// machine's `Cancelled` answer settles naming it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) cancelled: Option<DurableCancel>,
}

/// Who cancelled a batch and when, as its task and its durable settlement
/// both record it.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct DurableCancel {
    pub by: String,
    pub at_ms: i64,
}

impl DurableCancel {
    pub(crate) fn now(by: &str) -> Self {
        Self {
            by: by.to_owned(),
            at_ms: chrono::Utc::now().timestamp_millis(),
        }
    }

    /// The detail a batch this cancel ended settles with.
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
    /// A settlement for the batch of `run-1`, as a test persists one.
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
            late_cancel: None,
            cancelled: None,
        }
    }

    /// The same settlement, publishing to bookmark `rev` of `store`, the
    /// project store backed by `repository`, which was at `commit_id` when
    /// the batch was routed.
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

    pub(crate) fn commits(&self) -> bool {
        self.commit_msg.is_some()
    }

    /// The placement template, which an adopted attempt's transfers are
    /// authorized against.
    pub(crate) fn routed_request(&self) -> Option<&CellRequest> {
        self.routed_request.as_ref()
    }
}

/// A batch that never ran: nothing executed and nothing was committed.
pub const RUN_NOT_EXECUTED: &str = "This run could not execute";
/// A batch whose commands ran but whose changes could not be committed.
pub const RUN_NOT_PUBLISHED: &str =
    "This run's commands ran but their changes could not be published";
/// A batch handed to a machine that never answered for it, so whether its
/// commands ran is not known.
pub const RUN_OUTCOME_UNKNOWN: &str = "This run's outcome is unknown";
/// A batch abandoned before it finished.
pub const RUN_CANCELLED: &str = "Run cancelled";

/// Openings that mark a run envelope as a failure of the run itself rather than a
/// command result.
///
/// A failure composed through the callback's run-failure formatter is typed by the
/// envelope's `batch` status, which is what callers read first
/// ([`cairn_common::read::RunBatchEnvelope::is_error`]). Some failure texts still
/// reach an envelope as text only (a lost or abandoned batch's), so a caller
/// that consumes runs programmatically — action runs, in
/// [`crate::execution::actions`] — also classifies by these openings. That makes
/// this wording a contract between the two surfaces rather than free prose:
/// reword the constants above, never the literal at a use site, or a failed run
/// silently reads as a successful one.
pub(crate) const RUN_FAILURE_OPENINGS: &[&str] = &[
    RUN_NOT_EXECUTED,
    RUN_OUTCOME_UNKNOWN,
    RUN_NOT_PUBLISHED,
    RUN_CANCELLED,
];

/// The sha a run's commit barrier reported (`✓ Committed changes (<sha>)`, or
/// its `⚠️` form when an item failed).
///
/// The barrier line follows the batch's command output, which can itself
/// contain either marker (a grep over this very code, say), so the last
/// occurrence of any marker wins and only a hex sha is accepted.
pub fn run_commit_sha(tool_result: &str) -> Option<String> {
    let start = [
        super::commit_barrier::COMMITTED_MARKER,
        super::commit_barrier::COMMITTED_DESPITE_FAILURE_MARKER,
    ]
    .iter()
    .filter_map(|marker| tool_result.rfind(marker).map(|at| at + marker.len()))
    .max()?;
    let rest = &tool_result[start..];
    let sha = &rest[..rest.find(')')?];
    let is_sha = (7..=64).contains(&sha.len()) && sha.bytes().all(|b| b.is_ascii_hexdigit());
    is_sha.then(|| sha.to_string())
}

/// Whether a composed run envelope reports a failure of the run itself.
pub fn envelope_reports_run_failure(text: &str) -> bool {
    RUN_FAILURE_OPENINGS
        .iter()
        .any(|opening| text.starts_with(opening))
}

/// Where a job's process batch obtains its checkout.
///
/// `Home` runs inside the job's execution environment, pinned to the machine
/// holding it. `Detached` runs on whatever machine the batch's own selector
/// names, from the transferable object repository at the branch head.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BatchResidence {
    Home,
    Detached,
}

/// Everything the batch tail needs, owned and `'static` so one settlement can
/// outlive the call that started it.
///
/// Both the synchronous path and the suspended path settle through the same
/// function with the same context. That is what makes publication
/// duration-invariant by construction rather than by two code paths agreeing.
pub struct RunBatchSettlement {
    pub compile_coordinates: Option<super::super::branch::RunCompileCoordinates>,
    pub compile_attempt: Option<String>,
    /// The standing grants this batch cites, logged as uses once the
    /// executor reports the items it ran.
    pub cited: Option<crate::standing_grants::Cited>,
    pub request: McpCallbackRequest,
    pub run_context: Option<crate::callback::run_context::RunContext>,
    pub commit_msg: Option<String>,
    /// A `branch:` run: a verdict about another revision, never published.
    pub verdict_only: bool,
    /// For a `branch:` run, the label naming the revision it ran against.
    pub revision_label: Option<String>,
    pub logical_resolution: Option<super::super::branch::BranchResolution>,
    pub snapshot_attribution: std::sync::Arc<std::sync::Mutex<Option<SnapshotAttribution>>>,
    pub store_lock: Option<std::path::PathBuf>,
    pub routed_request: Option<CellRequest>,
    pub cwd: String,
    pub tool_use_id: String,
    pub cd_advisory: String,
    pub interpreter_tip: Option<&'static str>,
    pub vcs: Option<Box<dyn crate::git::worktree_vcs::WorktreeVcs>>,
    pub status_before: Option<crate::git::worktree_vcs::VcsSnapshot>,
    /// A non-empty reason opting this batch out of the conflict-marker guard.
    pub marker_escape: Option<String>,
    /// The node scratch as its authority stood when the batch was granted.
    pub node_scratch: Option<crate::node_scratch::NodeScratch>,
    /// What the node scratch's holders' affinity did with this batch, when it
    /// named no machine of its own.
    pub scratch_affinity: Option<String>,
    /// The node's placement default, when it is what placed this batch. Every
    /// refusal carries its suffix.
    pub node_default: Option<crate::fleet::placement_default::PlacementDefault>,
    /// The note that the fleet cleared the node's default, owed to this
    /// result's opening.
    pub default_clear_notice: Option<String>,
    /// For each read-shaped item that ran here rather than being served as a
    /// read, its index and the trailing `↳ machine:` line saying why
    /// (`read_equivalent`).
    pub machine_notes: Vec<(usize, String)>,
    /// Set only on a settlement rebuilt by a later runner process for a batch
    /// an earlier one may already have published: before landing, look for a
    /// landing recorded under this batch's key since this instant.
    pub prior_publication_since_ms: Option<i64>,
    /// How many items the batch holds, so an item a sequential batch stopped
    /// before still has a status. Zero when it is not known (a settlement
    /// rebuilt after a restart), and then only the items that reported do.
    pub item_count: usize,
}

impl RunBatchSettlement {
    pub fn apply_compile_binding(&mut self, control: &super::BatchControl) {
        let bound = control.persisted();
        self.compile_attempt = bound
            .as_ref()
            .and_then(|record| record.compile_attempt.clone());
        self.compile_coordinates = bound.and_then(|record| record.compile_coordinates);
    }

    /// The settlement's data half, for the batch's durable row.
    pub fn persist(&self, residence: BatchResidence) -> PersistedSettlement {
        PersistedSettlement {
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
            late_cancel: None,
            cancelled: None,
        }
    }

    /// Rebuild a settlement from its data half, in a runner process that did
    /// not start the batch. Publication looks first for a landing an earlier
    /// process recorded for it since `started_ms`.
    pub(crate) async fn reconstruct(
        orch: &Orchestrator,
        persisted: &PersistedSettlement,
        started_ms: i64,
    ) -> (Self, BatchResidence) {
        let run_context =
            crate::callback::run_context::lookup_run_routed(&orch.db, &persisted.request)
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
            // A batch settled after a runner restart carries no citation in
            // its persisted record, so its uses are not logged.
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
            prior_publication_since_ms: Some(started_ms),
            item_count: 0,
        };
        let residence = if persisted.detached {
            BatchResidence::Detached
        } else {
            BatchResidence::Home
        };
        (settlement, residence)
    }

    /// Whether the batch's tracked edits were undone rather than published.
    /// Decided by where the batch actually ran, which placement reports back:
    /// a batch can detach after its environment turns out to be elsewhere.
    pub(crate) fn discards_tracked_changes(&self, residence: BatchResidence) -> bool {
        self.verdict_only || (residence == BatchResidence::Detached && self.commit_msg.is_none())
    }
}
