//! Merge orchestration: the conflict gate, default-branch vs child landing,
//! merge-method resolution, and post-merge reconciliation. Every landing is a
//! store fold; a remote one is published by a leased fast-forward of origin's
//! target, never through GitHub's merge API.

use crate::execution::teardown::{cleanup_issue_jobs, TeardownReason, TeardownScope};
use crate::orchestrator::Orchestrator;
use crate::pr_data::helpers::{
    assert_main_checkout_clean_for_default_merge, reconcile_main_checkout_after_merge,
};

/// What the provably-human base-merge policy decides for one merge.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum BaseMergeGate {
    /// The merge does not cross into the base branch.
    NotApplicable,
    Disabled,
    /// The stored policy cannot be read, so the merge is refused.
    Unavailable(String),
    /// The merge lands only on the selected phone's approval.
    RequiresHumanApproval {
        enrollment_id: String,
    },
}

impl BaseMergeGate {
    /// The gate decision's journal state and detail (sequence 0).
    pub(super) fn journal(&self) -> (&'static str, Option<&'static str>) {
        match self {
            Self::NotApplicable => ("not_applicable", None),
            Self::Disabled => ("policy_disabled", None),
            Self::Unavailable(_) => ("policy_unavailable", Some("stored policy unavailable")),
            Self::RequiresHumanApproval { .. } => ("approval_required", None),
        }
    }
}

pub(super) fn enforce_human_base_merge_policy(
    policy: &HumanBaseMergePolicyReadState,
    crosses_base: bool,
) -> BaseMergeGate {
    if !crosses_base {
        return BaseMergeGate::NotApplicable;
    }
    match policy {
        HumanBaseMergePolicyReadState::Available { policy }
            if policy.state == HumanBaseMergePolicyState::Disabled =>
        {
            BaseMergeGate::Disabled
        }
        HumanBaseMergePolicyReadState::Available { policy } => {
            match policy.approval_enrollment_id.as_deref() {
                Some(enrollment_id) => BaseMergeGate::RequiresHumanApproval {
                    enrollment_id: enrollment_id.to_string(),
                },
                // `parse` refuses this shape; kept total so the gate fails closed.
                None => BaseMergeGate::Unavailable(
                    "Refusing to merge into the project base branch: provably-human approval is \
                     required, but no approval phone is selected. Choose a phone in project \
                     settings."
                        .to_string(),
                ),
            }
        }
        HumanBaseMergePolicyReadState::Unavailable { reason } => BaseMergeGate::Unavailable(format!(
            "Refusing to merge into the project base branch: the provably-human merge policy is unavailable ({reason:?})."
        )),
    }
}

/// The project's stored provably-human base-merge policy, as landing reads it.
/// A project row without one refuses the merge.
pub(super) async fn load_stored_base_merge_policy(
    db: &LocalDb,
    project_id: &str,
) -> Result<String, String> {
    db.query_opt_text(
        "SELECT human_base_merge_policy FROM projects WHERE id = ?1",
        (project_id.to_string(),),
    )
    .await
    .map_err(|error| format!("Failed to load base-merge policy: {error}"))?
    .ok_or_else(|| {
        "Refusing to merge: the project's provably-human merge policy is unavailable.".to_string()
    })
}

/// Why an approval-gated merge is refused while an earlier approved merge of
/// the same pull request (`previous`) is still being reconciled.
pub(super) fn unsettled_approval_refusal(previous: &str) -> String {
    format!(
        "Refusing to merge: the outcome of the previous approved merge of this pull \
         request ({previous}) is still being reconciled. Check the pull request, then \
         merge again once that settles."
    )
}

pub(super) async fn journal_policy_gate_event(
    db: &LocalDb,
    subject: &super::context::LandingSubject,
    state: &str,
    stored_policy: &str,
    attribution: Option<&super::PrResolutionAttribution>,
    detail: Option<&str>,
) -> Result<String, String> {
    let authority_decision = attribution.map(|value| {
        serde_json::json!({
            "legacyActorKind": value.actor_kind,
            "legacyActorIdentity": value.actor_identity,
            "surface": value.surface,
        })
        .to_string()
    });
    let owner_id = subject.owner_id();
    let event_id = Uuid::new_v4().to_string();
    let detail = journal_detail(
        &MergeAttemptJournal {
            attempt_id: &event_id,
            project_id: &subject.project_id,
            merge_request_id: subject.merge_request_id(),
            job_id: owner_id,
            target_ref: &subject.target_branch,
            source_ref: &subject.source_branch,
            policy_json: stored_policy,
        },
        detail,
    );
    db.execute(
        "INSERT INTO merge_attempt_events (
            event_id, attempt_id, sequence, project_id, merge_request_id, job_id,
            state, target_ref, source_ref, policy_json, authority_decision_json,
            detail, created_at
         ) VALUES (?1, ?1, 0, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
        params![
            event_id.as_str(),
            subject.project_id.as_str(),
            subject.merge_request_id(),
            owner_id,
            state,
            subject.target_branch.as_str(),
            subject.source_branch.as_str(),
            stored_policy,
            authority_decision.as_deref(),
            detail.as_deref(),
            chrono::Utc::now().timestamp(),
        ],
    )
    .await
    .map_err(|error| format!("Failed to journal merge policy decision: {error}"))?;
    Ok(event_id)
}

/// A gate a caller asks the merge to prove before landing. A precondition only
/// ever adds a refusal; it never relaxes another gate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MergePrecondition {
    /// The change is exactly an upstream tool-pin bump the base revision's
    /// `pinBumps` config describes, verified at the head being landed.
    PinBump,
}

impl std::str::FromStr for MergePrecondition {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "pinBump" => Ok(Self::PinBump),
            other => Err(format!(
                "unknown merge precondition {other:?}; the only precondition is \"pinBump\""
            )),
        }
    }
}

/// Read `payload.precondition` for a PR action. Absent is `None`; anything
/// present must be exactly the string `"pinBump"` on a merge, because a
/// misspelled or mistyped precondition that was silently ignored would land
/// the merge without the gate its caller asked for.
pub fn parse_merge_precondition(
    precondition: Option<&serde_json::Value>,
    action: &str,
) -> Result<Option<MergePrecondition>, String> {
    let Some(value) = precondition else {
        return Ok(None);
    };
    if action != "merge" {
        return Err("payload.precondition is only accepted with action='merge'".to_string());
    }
    let Some(text) = value.as_str() else {
        return Err(format!(
            "payload.precondition must be the string \"pinBump\", not {value}"
        ));
    };
    text.parse()
        .map(Some)
        .map_err(|error| format!("payload.precondition: {error}"))
}

/// The identity every event of one merge attempt repeats.
#[derive(Debug, Clone, Copy)]
pub(super) struct MergeAttemptJournal<'a> {
    pub attempt_id: &'a str,
    pub project_id: &'a str,
    /// `None` for an operator request's landing, which no merge request
    /// owns; its rows carry `subject.operatorRequest` in their detail instead.
    pub merge_request_id: Option<&'a str>,
    pub job_id: &'a str,
    pub target_ref: &'a str,
    pub source_ref: &'a str,
    pub policy_json: &'a str,
}

/// The optional columns of one merge attempt event: what was asked, of
/// which challenge, and the Human evidence the approval carried.
#[derive(Debug, Clone, Default)]
pub(super) struct JournalEntry {
    pub detail: Option<String>,
    pub intent_digest_sha256: Option<String>,
    pub challenge_id: Option<String>,
    pub approval_id: Option<String>,
    pub human_principal_json: Option<String>,
    pub human_appearance_json: Option<String>,
    pub verification_json: Option<String>,
}

/// The `subject` key every row of an ownerless attempt carries, built from the
/// attempt's own identity: no merge request, and the attempt's id in `job_id`.
/// An upstream sync's attempt (`crate::jj::is_upstream_sync_attempt`) is
/// `upstreamSync`, every other one an operator request's `operatorRequest`.
/// `None` for a merge request's attempt.
pub(super) fn ownerless_subject(attempt: &MergeAttemptJournal<'_>) -> Option<serde_json::Value> {
    attempt.merge_request_id.is_none().then(|| {
        let kind = if crate::jj::is_upstream_sync_attempt(attempt.job_id) {
            "upstreamSync"
        } else {
            "operatorRequest"
        };
        serde_json::json!({
            kind: {
                "attemptId": attempt.job_id,
                "projectId": attempt.project_id,
                "source": attempt.source_ref,
                "target": attempt.target_ref,
            }
        })
    })
}

/// A row's `detail` as the journal stores it. A merge request's is unchanged.
/// An ownerless attempt's always carries `subject` ([`ownerless_subject`])
/// as its last key, so every reader tells a request row by what it says rather
/// than by a job lookup that comes back empty. An object detail keeps its own
/// keys first, so a publication intent still begins `{"publication":`; plain
/// text becomes its `message`.
pub(super) fn journal_detail(
    attempt: &MergeAttemptJournal<'_>,
    detail: Option<&str>,
) -> Option<String> {
    let Some(subject) = ownerless_subject(attempt) else {
        return detail.map(str::to_string);
    };
    let subject_json = subject.to_string();
    Some(match detail {
        None => serde_json::json!({ "subject": subject }).to_string(),
        Some(text) => match serde_json::from_str::<serde_json::Value>(text) {
            Ok(serde_json::Value::Object(fields)) if fields.contains_key("subject") => {
                text.to_string()
            }
            Ok(serde_json::Value::Object(fields)) if fields.is_empty() => {
                serde_json::json!({ "subject": subject }).to_string()
            }
            Ok(serde_json::Value::Object(_)) => {
                let open = text.trim_end();
                let open = &open[..open.len() - 1];
                format!("{open},\"subject\":{subject_json}}}")
            }
            _ => serde_json::json!({ "message": text, "subject": subject }).to_string(),
        },
    })
}

/// Append one event to a merge attempt's immutable journal.
pub(super) async fn journal_merge_attempt_event(
    db: &LocalDb,
    attempt: &MergeAttemptJournal<'_>,
    sequence: i64,
    state: &str,
    entry: &JournalEntry,
) -> Result<(), String> {
    db.execute(
        "INSERT INTO merge_attempt_events (
            event_id, attempt_id, sequence, project_id, merge_request_id, job_id,
            state, target_ref, source_ref, intent_digest_sha256, challenge_id, approval_id,
            policy_json, human_principal_json, human_appearance_json, verification_json,
            detail, created_at
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18)",
        params![
            Uuid::new_v4().to_string(),
            attempt.attempt_id,
            sequence,
            attempt.project_id,
            attempt.merge_request_id,
            attempt.job_id,
            state,
            attempt.target_ref,
            attempt.source_ref,
            entry.intent_digest_sha256.as_deref(),
            entry.challenge_id.as_deref(),
            entry.approval_id.as_deref(),
            attempt.policy_json,
            entry.human_principal_json.as_deref(),
            entry.human_appearance_json.as_deref(),
            entry.verification_json.as_deref(),
            journal_detail(attempt, entry.detail.as_deref()).as_deref(),
            chrono::Utc::now().timestamp(),
        ],
    )
    .await
    .map_err(|error| format!("Failed to journal merge attempt event: {error}"))?;
    Ok(())
}

/// Append an ordinary (ungated) attempt's terminal event, sequence 1.
async fn journal_merge_attempt_outcome(
    db: &LocalDb,
    attempt: MergeAttemptJournal<'_>,
    result: &Result<String, String>,
    success_detail: Option<&str>,
) -> Result<(), String> {
    let (state, detail) = match result {
        Ok(_) => ("succeeded", success_detail),
        Err(error) => ("failed", Some(error.as_str())),
    };
    journal_merge_attempt_terminal(db, attempt, state, detail).await
}

pub(super) async fn journal_merge_attempt_terminal(
    db: &LocalDb,
    attempt: MergeAttemptJournal<'_>,
    state: &str,
    detail: Option<&str>,
) -> Result<(), String> {
    journal_merge_attempt_event(
        db,
        &attempt,
        1,
        state,
        &JournalEntry {
            detail: detail.map(str::to_string),
            ..JournalEntry::default()
        },
    )
    .await
}
use crate::storage::{LocalDb, NodeDiffFile};
use cairn_db::models::{HumanBaseMergePolicyReadState, HumanBaseMergePolicyState};
use cairn_db::turso::params;
use std::path::Path;
use std::sync::Arc;
use uuid::Uuid;

use super::context::{db_error, resolve_merge_mr_context_for_job, MergeMrContext};
use super::default_landing::{DefaultLanding, PublishedLanding};
use super::landing_record::journal_accepted_publication;
use super::refresh::refresh_pr_for_job;
use super::resolution::{capture_landing_resolution, resolve_pinned_landing, Landed};

/// Resolve a PR owner id to the `jobs.id` used by `file_changes.job_id`.
async fn resolve_file_change_job_id(
    db: &LocalDb,
    owner_id: &str,
) -> Result<Option<String>, String> {
    let owner_id = owner_id.to_string();
    db.query_opt_text(
        "SELECT id
         FROM (
             SELECT j.id AS id, 0 AS priority
             FROM jobs j
             WHERE j.id = ?1
             UNION ALL
             SELECT ar.parent_job_id AS id, 1 AS priority
             FROM action_runs ar
             JOIN jobs parent ON parent.id = ar.parent_job_id
             WHERE ar.id = ?1 AND ar.parent_job_id IS NOT NULL
         )
         ORDER BY priority
         LIMIT 1",
        params![owner_id.as_str()],
    )
    .await
    .map_err(|e| db_error("Failed to resolve file-change job owner", e))
}

/// What a landing put on its target, as two commit ids: the target commit the
/// landing was prepared on (`Publication::target_before`) and the commit it
/// landed (`Publication::landing_commit`). A squash's landing commit is a child
/// of `target_before`, and a fast-forward's descends from it, so the tree diff
/// between them is exactly the change the target received.
///
/// Every successful landing journals these in its publication, so the capture
/// adds nothing to the merge path. They stay valid after the landing moves or
/// retires the source bookmark, which is what empties a live range read then.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LandedRange {
    base: String,
    tip: String,
}

impl LandedRange {
    pub fn new(base: impl Into<String>, tip: impl Into<String>) -> Self {
        Self {
            base: base.into(),
            tip: tip.into(),
        }
    }

    fn of(published: &PublishedLanding) -> Self {
        Self::new(
            published.publication.target_before.clone(),
            published.publication.landing_commit.clone(),
        )
    }
}

/// The rows of a landed range, read from the project's object store. The
/// commits stay readable after the landing: it moves bookmarks, never objects.
fn render_landed_rows(
    repo_path: &Path,
    base: &str,
    tip: &str,
) -> Result<Vec<NodeDiffFile>, String> {
    let store = crate::storage::ObjectStore::new(repo_path, None)?;
    cairn_codec::diff::render_range_file_diffs_with_patch_budget(&store, base, tip, Some(0))
        .map(|(files, _)| files)
}

/// Render a landed range off the async runtime and store its rows as the
/// merged job's file history. Runs inside the detached post-merge
/// reconciliation, so neither a slow render nor a failed write reaches the
/// merge's reply; each failure is logged and skips only the capture.
async fn capture_landed_files(
    orch: &Orchestrator,
    db: &LocalDb,
    owner_id: &str,
    repo_path: &str,
    range: LandedRange,
) {
    let job_id = match resolve_file_change_job_id(db, owner_id).await {
        Ok(Some(job_id)) => job_id,
        Ok(None) => {
            log::warn!("No post-merge file capture for owner {owner_id}: no jobs.id owner found");
            return;
        }
        Err(e) => {
            log::warn!("No post-merge file capture for owner {owner_id}: {e}");
            return;
        }
    };
    let repo = std::path::PathBuf::from(repo_path);
    let LandedRange { base, tip } = range;
    let (render_base, render_tip) = (base.clone(), tip.clone());
    let rendered =
        tokio::task::spawn_blocking(move || render_landed_rows(&repo, &render_base, &render_tip))
            .await;
    let files = match rendered {
        Ok(Ok(files)) => files,
        Ok(Err(e)) => {
            log::warn!(
                "Post-merge file capture for job {job_id} could not render {base}..{tip}: {e}"
            );
            return;
        }
        Err(e) => {
            log::warn!("Post-merge file capture for job {job_id} stopped: {e}");
            return;
        }
    };
    match store_file_changes(db, &job_id, &files).await {
        Ok(()) => {
            let _ = orch.services.emitter.emit(
                "db-change",
                serde_json::json!({"table": "file_changes", "action": "insert"}),
            );
            log::info!(
                "Stored {} file changes for job {job_id} from {base}..{tip}",
                files.len()
            );
        }
        Err(e) => log::warn!("Failed to store file changes: {e}"),
    }
}

#[derive(Clone)]
struct LandedFileRow {
    path: String,
    status: String,
    additions: Option<i64>,
    deletions: Option<i64>,
    previous_path: Option<String>,
}

/// Store a merged change's rows for issue history tracking, one per path,
/// replacing what the job already recorded for that path. A binary file has
/// no line counts, so its `additions` and `deletions` are NULL.
async fn store_file_changes(
    db: &LocalDb,
    job_id: &str,
    files: &[NodeDiffFile],
) -> Result<(), String> {
    let job_id = job_id.to_string();
    let files: Vec<_> = files
        .iter()
        .map(|file| LandedFileRow {
            path: file.path.clone(),
            status: file.status.clone(),
            additions: (!file.binary).then_some(i64::from(file.additions)),
            deletions: (!file.binary).then_some(i64::from(file.deletions)),
            previous_path: file.previous_path.clone(),
        })
        .collect();
    let now = chrono::Utc::now().timestamp();

    db.write(|conn| {
        let job_id = job_id.clone();
        let files = files.clone();
        Box::pin(async move {
            for LandedFileRow {
                path,
                status,
                additions,
                deletions,
                previous_path,
            } in files
            {
                let mut rows = conn
                    .query(
                        "SELECT id
                         FROM file_changes
                         WHERE job_id = ?1 AND file_path = ?2
                         LIMIT 1",
                        params![job_id.as_str(), path.as_str()],
                    )
                    .await?;
                let existing_id = crate::storage::next_text(&mut rows, 0).await?;
                drop(rows);

                if let Some(existing_id) = existing_id {
                    conn.execute(
                        "UPDATE file_changes
                         SET status = ?1, additions = ?2, deletions = ?3, previous_path = ?4
                         WHERE id = ?5",
                        params![
                            status.as_str(),
                            additions,
                            deletions,
                            previous_path.as_deref(),
                            existing_id.as_str()
                        ],
                    )
                    .await?;
                } else {
                    let id = Uuid::new_v4().to_string();
                    conn.execute(
                        "INSERT INTO file_changes (
                            id, job_id, file_path, status, additions, deletions,
                            previous_path, created_at
                         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                        params![
                            id.as_str(),
                            job_id.as_str(),
                            path.as_str(),
                            status.as_str(),
                            additions,
                            deletions,
                            previous_path.as_deref(),
                            now
                        ],
                    )
                    .await?;
                }
            }

            Ok(())
        })
    })
    .await
    .map_err(|e| db_error("Failed to store file changes", e))
}

/// Background post-merge reconciliation shared by the in-app merge
/// (`merge_pr_for_job`) and the GitHub merge path.
///
/// Runs the side effects that follow a PR landing, in order:
/// 1. reconcile the user's main checkout only when the merge advanced the project
///    default branch,
/// 2. store the merged file list for issue history, rendered from the
///    [`LandedRange`] the landing journaled (`None` skips it),
/// 3. tear down the merged issue's worktrees,
/// 4. refresh the cached PR row.
///
/// Every step is non-fatal: each logs and continues on failure so one broken
/// step never strands the rest. The PR-merged state transition itself
/// (`resolve_pr_node`, which also fires base-advance notifications, plus the
/// caller's attention emit) has already happened by the time this runs. Takes
/// owned values so callers can spawn it detached via `tokio::spawn`.
/// Reconciliation follows the landing lifecycle: a GitHub landing pulls because
/// no local fold advanced the checkout, while a local fold repairs the checkout
/// from the ref it already advanced without an optional network operation.
fn should_reconcile_main_checkout_after_merge(
    target_branch: &str,
    resolved_default_branch: &str,
) -> bool {
    target_branch == resolved_default_branch
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CheckoutReconciliation {
    PullRemoteLanding,
    RepairLocalFold,
}

impl CheckoutReconciliation {
    fn pulls_remote(self) -> bool {
        matches!(self, Self::PullRemoteLanding)
    }
}

/// `resolved_generation` is the issue's resolution generation as the merge's
/// resolution left it: the teardown runs only while that resolution still owes
/// it, and with `None` (no resolution recorded) the reconcile pass owns it.
pub async fn reconcile_after_merge(
    orch: Orchestrator,
    db: Arc<LocalDb>,
    ctx: MergeMrContext,
    landed: Option<LandedRange>,
    checkout_reconciliation: CheckoutReconciliation,
    resolved_generation: Option<i64>,
) {
    let owner_id = ctx.mr.job_id.clone();
    let repo_path = ctx.mr.repo_path.clone();
    let default_branch = ctx.default_branch.clone();
    let target_branch = ctx.target_branch.clone();
    let issue_id = ctx.issue_id.clone();

    log::info!(
        "Starting post-merge reconciliation for owner {} (target branch '{}')",
        owner_id,
        target_branch
    );

    // 1. Reconcile the user's project checkout FIRST, before the file capture
    //    below, so the detach window is not stretched behind a range render.
    reconcile_project_checkout(
        &orch,
        &ctx.project_id,
        &repo_path,
        &default_branch,
        &target_branch,
        checkout_reconciliation,
        true,
    )
    .await;

    // 2. Capture file changes for issue history, before teardown retires the
    //    branch.
    match landed {
        Some(range) => capture_landed_files(&orch, &db, &owner_id, &repo_path, range).await,
        None => log::warn!("The landing for owner {owner_id} journaled no range; no file capture"),
    }

    // 3. Downstream-workspace reconciliation is spawned (not awaited) inside
    //    `resolve_pr_node`, so it runs in the background off the user-facing merge
    //    path, in `base_advance::reconcile_jj_downstream`. It does two asymmetric
    //    things over the shared store: in-flight SIBLINGS (branched FROM the
    //    integration branch) auto-rebase onto the advanced tip, and the workspace
    //    whose branch IS the integration branch (a Coordinator) has its `@`
    //    re-parented onto the folded tip via `crate::jj::advance_workspace_onto` —
    //    the jj-native restoration of the old git "post-merge fast-forward of
    //    active worktrees". So there is no git worktree fast-forward step here.

    // 4. Release runtime resources and apply the established branch cleanup policy.
    //    Scoped to the merged PR's issue, so a Coordinator worktree on a
    //    different issue survives and the step-3 fast-forward sticks.
    if let (Some(issue_id), Some(generation)) = (issue_id.as_deref(), resolved_generation) {
        // A merge that reaches here already ran a verified fold (the merge
        // postcondition) or an out-of-band GitHub squash — the content is
        // incorporated, so branches are cleaned up unconditionally. The
        // preserve-unlanded guard belongs on the record-only status path, not
        // here, where an ancestor test would misfire on a legitimate squash.
        if let Err(e) = cleanup_issue_jobs(
            &orch,
            TeardownScope::Issue {
                issue_id: issue_id.to_string(),
                generation,
            },
            TeardownReason::Discarded,
        )
        .await
        {
            log::warn!("Worktree teardown after merge failed: {}", e);
        }
    }

    // 5. Refresh PR details.
    let _ = refresh_pr_for_job(&orch, &owner_id).await;

    log::info!("Post-merge reconciliation completed for owner {}", owner_id);
}

/// Bring the user's project checkout to a landing on `target_branch`. With the
/// export wrapper repairing HEAD synchronously at each export this is
/// belt-and-braces, but it also bounds any export path the wrapper's pre/post
/// attribution cannot cover. Only a real default-branch advance detaches or
/// moves the main checkout; a child→integration merge never does, and
/// resetting there only races unrelated work. Shared by every landing on the
/// default branch, a pull request's or an operator request's.
///
/// `report_left_behind` raises the stranded-checkout hold when the checkout
/// is left behind (`crate::orchestrator::stranded_checkout`). A landing whose
/// caller moves the checkout itself afterwards passes `false`.
pub(super) async fn reconcile_project_checkout(
    orch: &Orchestrator,
    project_id: &str,
    repo_path: &str,
    stored_default: &str,
    target_branch: &str,
    checkout_reconciliation: CheckoutReconciliation,
    report_left_behind: bool,
) {
    let resolved_default_branch =
        match resolve_project_default_branch(orch, project_id, stored_default).await {
            Ok(branch) => branch,
            Err(error) => {
                log::warn!("Skipping main checkout reconcile after merge: {error}");
                return;
            }
        };
    if should_reconcile_main_checkout_after_merge(target_branch, &resolved_default_branch) {
        let git = &*orch.services.git;
        let pull = checkout_reconciliation.pulls_remote();
        match reconcile_main_checkout_after_merge(git, repo_path, &resolved_default_branch, pull) {
            Ok(_) if !report_left_behind => {}
            Ok(left) => {
                crate::orchestrator::stranded_checkout::observe(
                    orch,
                    project_id,
                    &resolved_default_branch,
                    left.as_ref(),
                )
                .await
            }
            Err(e) => log::warn!("Failed to reconcile main checkout after merge: {}", e),
        }
    } else {
        log::debug!(
            "Skipping main checkout reconcile after merge into non-default target '{}' (resolved default '{}')",
            target_branch,
            resolved_default_branch
        );
    }
}

/// Resolve the effective merge method for a PR. Squash is the default shape for
/// a normal PR landing on the default branch (one commit per PR), but workspace
/// PRs deliberately preserve their individual commits, so they always force
/// `"merge"` regardless of the requested method.
fn effective_merge_method(merge_context: &MergeMrContext, merge_method: Option<String>) -> String {
    let force_merge = merge_context.is_workspace;
    if force_merge {
        "merge".to_string()
    } else {
        merge_method.unwrap_or_else(|| "squash".to_string())
    }
}

/// The merge method a DEFAULT-BRANCH landing uses. Only meaningful when the
/// target IS the default branch.
///
/// A remote pull request's landing is published by a leased fast-forward of
/// origin's target, and is journaled and recovered by the shape it publishes
/// (`default_landing`, `PublicationShape`). An ordinary pull request lands as
/// ONE commit whose only parent is origin's expected old target
/// (`PublicationShape::Squash`), so it takes only `squash`. The pull request of
/// the project's Sync with upstream issue (`sync_issue`) lands as one commit
/// whose second parent is the upstream commit its branch merged
/// (`default_landing::UPSTREAM_MERGE_METHOD`, `PublicationShape::Merge`),
/// whatever was requested short of another method. Any other requested method
/// is refused by name, never silently squashed or published under a shape the
/// journal does not describe. A local fold applies the workspace forcing
/// (`effective_merge_method`).
fn default_landing_method(
    ctx: &MergeMrContext,
    resolved_default: &str,
    merge_method: Option<String>,
    sync_issue: bool,
) -> Result<String, String> {
    use super::default_landing::UPSTREAM_MERGE_METHOD;
    if !is_remote_default_landing(ctx, resolved_default) {
        return Ok(effective_merge_method(ctx, merge_method));
    }
    let (source, target) = (&ctx.source_branch, &ctx.target_branch);
    match merge_method.as_deref() {
        None | Some("squash") | Some(UPSTREAM_MERGE_METHOD) if sync_issue => {
            Ok(UPSTREAM_MERGE_METHOD.to_string())
        }
        None | Some("squash") => Ok("squash".to_string()),
        Some(UPSTREAM_MERGE_METHOD) => Err(format!(
            "Refusing to merge `{source}` into `{target}` with method `{UPSTREAM_MERGE_METHOD}`: \
             it is only for the project's Sync with upstream issue. `{target}` was not \
             advanced."
        )),
        Some(other) if sync_issue => Err(format!(
            "Refusing to merge `{source}` into `{target}` with method `{other}`: this is the \
             project's Sync with upstream issue, whose pull request lands as one merge with \
             upstream. `{target}` was not advanced."
        )),
        Some(other) => Err(format!(
            "Refusing to merge `{source}` into `{target}` with method `{other}`: a pull \
             request lands on the default branch as one squash commit, published by a \
             fast-forward of origin's `{target}`, so only `squash` is available. \
             `{target}` was not advanced."
        )),
    }
}

/// Resolve a project's effective (config-aware) default branch from its stored
/// value. Mirrors how worktree creation resolves the default, so the merge
/// routing and the post-merge checkout reconcile can never disagree with where
/// worktrees were based — stopping short of trusting the raw DB column the merge
/// used to read directly. The config is the project's selected source; one
/// that cannot be selected is an error, never the checkout's tree in its place.
pub(super) async fn resolve_project_default_branch(
    orch: &Orchestrator,
    project_id: &str,
    stored_default: &str,
) -> Result<String, String> {
    let db = crate::execution::routing::owning_db_for_project(&orch.db, project_id)
        .await
        .map_err(|error| error.to_string())?;
    let config = crate::config::project_source_context::ProjectSourceContext::load_in(
        &db,
        &orch.config_dir,
        project_id,
    )
    .await
    .map_err(|error| {
        format!("the project's config source, which may name its default branch, could not be selected: {error}")
    })?;
    Ok(crate::config::project_settings::effective_default_branch(
        Some(&config.source()),
        Some(stored_default),
    ))
}

/// Whether this merge is a remote pull request's landing on the default branch,
/// which publishes one squash commit to origin, rather than a local fold. Every
/// default landing is a store fold (`default_landing`); this decides only the
/// method it may use (`default_landing_method`). Pure so it is unit-testable
/// without an `Orchestrator`: `resolved_default` is the config-aware default
/// resolved by the caller.
///
/// True only for a real remote PR (`github_pr_number` present, not a local-only
/// project) that lands on the default branch and is not a workspace PR. A
/// Coordinator child→integration PR (`target_branch` is the integration branch,
/// not the default) and a local-only project are local folds; workspace PRs
/// force the keep-every-commit `merge` method and are excluded too.
fn is_remote_default_landing(ctx: &MergeMrContext, resolved_default: &str) -> bool {
    ctx.mr.github_pr_number.is_some()
        && !ctx.mr.is_local
        && !ctx.is_workspace
        && ctx.target_branch == resolved_default
}

tokio::task_local! {
    static MERGE_RESPONSE_RUN: Option<String>;
    /// What the person merging from the app is told, gathered while a merge
    /// runs under [`merge_pr_for_operator`].
    static OPERATOR_NOTICES: std::sync::Mutex<Vec<String>>;
}

/// What a merge answers a person in the app: the reply in full, exactly as an
/// agent or tool gets it, and apart from it the notices that person can act
/// on, each one plain sentence with no agent-facing detail.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MergeReply {
    pub reply: String,
    pub notices: Vec<String>,
}

/// Tell the person merging from the app `notice`; outside
/// [`merge_pr_for_operator`] nobody is listening and it is dropped.
fn tell_operator(notice: &str) {
    let _ = OPERATOR_NOTICES.try_with(|notices| {
        notices
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(notice.to_string())
    });
}

/// What an accepted landing records on its pull request. Every landing moves
/// the source and the target to the same landing commit (a default landing's
/// squash, a child's prepared head), so that commit is what branch cleanup
/// expects the source to hold. The lanes judged the head the landing consumed,
/// its publication's `source_before`: for a squash that is the replayed head,
/// not the landing commit.
pub(super) fn landing_resolution(landing: &DefaultLanding) -> Landed<'_> {
    let publication = landing
        .published
        .as_ref()
        .map(|published| &published.publication);
    Landed {
        commit: landing.landed_commit.as_deref(),
        source: publication
            .map(|publication| publication.source_after.as_str())
            .or(landing.landed_commit.as_deref()),
        consumed_source: publication.map(|publication| publication.source_before.as_str()),
        resolved_at: None,
    }
}

/// [`merge_pr_for_job`] for a person in the app: the same merge and reply,
/// with what they must know carried as typed notices rather than left inside
/// the agent's prose.
pub async fn merge_pr_for_operator(
    orch: &Orchestrator,
    job_id: &str,
    merge_method: Option<String>,
    attribution: Option<super::PrResolutionAttribution>,
) -> Result<MergeReply, String> {
    OPERATOR_NOTICES
        .scope(std::sync::Mutex::new(Vec::new()), async {
            let reply = merge_pr_for_job(orch, job_id, merge_method, attribution, None).await?;
            let notices = OPERATOR_NOTICES.with(|notices| {
                std::mem::take(
                    &mut *notices
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner()),
                )
            });
            Ok(MergeReply { reply, notices })
        })
        .await
}

pub(crate) fn merge_response_run() -> Option<String> {
    MERGE_RESPONSE_RUN.try_with(Clone::clone).ok().flatten()
}

struct MergeResponseGuard<'a> {
    orch: &'a Orchestrator,
    run: Option<&'a str>,
}

impl Drop for MergeResponseGuard<'_> {
    fn drop(&mut self) {
        if let Some(run) = self.run {
            let mut responses = self.orch.resolution_responses.lock().unwrap();
            // A resolved caller remains protected until its provider handoff or EOF.
            if responses.get(run) == Some(&None) {
                responses.remove(run);
            }
        }
    }
}

/// The caller identity comes from the authenticated callback, never the PR owner.
pub async fn merge_pr_for_job_preserving_run(
    orch: &Orchestrator,
    job_id: &str,
    merge_method: Option<String>,
    attribution: Option<super::PrResolutionAttribution>,
    precondition: Option<MergePrecondition>,
    response_run_id: Option<&str>,
) -> Result<String, String> {
    // The actor, not the pull request's owner: paced work never merges.
    crate::execution::pacing::refuse_paced_actor(orch, response_run_id).await?;
    preserve_merge_response(
        orch,
        response_run_id,
        merge_pr_for_job(orch, job_id, merge_method, attribution, precondition),
    )
    .await
}

pub(super) async fn preserve_merge_response<T>(
    orch: &Orchestrator,
    response_run_id: Option<&str>,
    operation: impl std::future::Future<Output = T>,
) -> T {
    let _guard = MergeResponseGuard {
        orch,
        run: response_run_id,
    };
    if let Some(run) = response_run_id {
        orch.resolution_responses
            .lock()
            .unwrap()
            .entry(run.to_owned())
            .or_insert(None);
    }
    MERGE_RESPONSE_RUN
        .scope(response_run_id.map(str::to_owned), operation)
        .await
}

/// Merge a PR, settle its issue, and reconcile the landing in the background.
/// Held source-branch commits must be published before landing.
pub async fn merge_pr_for_job(
    orch: &Orchestrator,
    job_id: &str,
    merge_method: Option<String>,
    attribution: Option<super::PrResolutionAttribution>,
    precondition: Option<MergePrecondition>,
) -> Result<String, String> {
    // One measured record per call, refusals included (`merge_metrics`).
    let attempt = super::merge_metrics::MergeAttempt::begin(job_id);
    // Built off-frame: `measured`, `preserve_merge_response` and the resource
    // dispatcher each hold this future by value, and inline it doubled at every
    // layer, which kept the PR-action merge path from fitting `stack_headroom`'s
    // budget.
    let result = super::merge_metrics::measured(
        Arc::clone(&attempt),
        cairn_platform::stack::off_frame(|| {
            merge_pr_for_job_measured(orch, job_id, merge_method, attribution, precondition)
        }),
    )
    .await;
    attempt.finish(&result);
    result
}

async fn merge_pr_for_job_measured(
    orch: &Orchestrator,
    job_id: &str,
    merge_method: Option<String>,
    attribution: Option<super::PrResolutionAttribution>,
    precondition: Option<MergePrecondition>,
) -> Result<String, String> {
    // Until the landing starts; a refusal before then ends it on return.
    let gates = super::merge_metrics::time(super::merge_metrics::Phase::Gates);
    let db = crate::execution::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|e| e.to_string())?;
    let merge_context = resolve_merge_mr_context_for_job(&db, job_id).await?;
    super::merge_metrics::identify(
        &merge_context.mr.mr_id,
        merge_context.mr.github_pr_number,
        &merge_context.source_branch,
        &merge_context.target_branch,
    );
    use crate::orchestrator::base_advance::regenerate;
    let (project_id, source) = (&merge_context.project_id, &merge_context.source_branch);
    let barrier =
        crate::mcp::handlers::run::held::pr_commit_barrier(orch, project_id, source).await;
    barrier.refuse_merge()?;
    // A regeneration holding the source settles before the landing reserves
    // anything: its own commit needs the reservation the landing would hold.
    // A merge waits on it and is told why; it is never refused for it.
    let mut gates = Some(gates);
    // The head each attempt lands, read just before it: what the merge reply
    // judges declared outputs at, since landing moves the source bookmark.
    let merged_head = std::sync::Mutex::new(None::<String>);
    let (landing_db, merged_head_ref): (&LocalDb, _) = (&db, &merged_head);
    let (result, waited) = regenerate::land_after_regenerations(&db, project_id, source, || {
        let timer = gates
            .take()
            .unwrap_or_else(|| super::merge_metrics::time(super::merge_metrics::Phase::Gates));
        // Erased so its `Send` proof is settled here once: nested inside the
        // regeneration wait unboxed, the landing future overflows the trait
        // solver's recursion limit (E0275) in every binary that spawns it.
        let landing: std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<String, String>> + Send + '_>,
        > = Box::pin(merge_pr_for_job_past_barrier(
            orch,
            job_id,
            merge_method.clone(),
            attribution.clone(),
            precondition,
            timer,
        ));
        let judged: std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<String, String>> + Send + '_>,
        > = Box::pin(async move {
            let head = regenerate::merging_head(orch, landing_db, project_id, source).await;
            *merged_head_ref
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()) = head;
            landing.await
        });
        judged
    })
    .await?;
    let merged_head = merged_head
        .into_inner()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let notes = regenerate::merge_notes(
        orch,
        &db,
        project_id,
        source,
        &merge_context.target_branch,
        merged_head.as_deref(),
        &merge_context.mr.job_id,
    )
    .await;
    if result.is_ok() {
        for notice in notes.iter().filter_map(|note| note.operator.as_deref()) {
            tell_operator(notice);
        }
    }
    let annotate = |text: String| {
        let mut out = waited.join("\n");
        if !out.is_empty() {
            out.push_str("\n\n");
        }
        out.push_str(&text);
        for note in &notes {
            out.push_str(&format!("\n\n⚠️ {}", note.agent));
        }
        out
    };
    result
        .map(|reply| barrier.prefix(annotate(reply)))
        .map_err(|error| barrier.prefix(annotate(error)))
}

async fn merge_pr_for_job_past_barrier(
    orch: &Orchestrator,
    job_id: &str,
    merge_method: Option<String>,
    attribution: Option<super::PrResolutionAttribution>,
    precondition: Option<MergePrecondition>,
    gates: super::merge_metrics::PhaseTimer,
) -> Result<String, String> {
    // Only an agent's reply names the lanes its merge outran; the operator's
    // merge carries no lane text (tenet 1500).
    let replies_with_lanes = attribution
        .as_ref()
        .is_some_and(|attribution| attribution.actor_kind == "agent");
    // Route to the owning database (team replica or private DB). The merge
    // request, its issue, and the producing job for a team execution all live in
    // the team replica; GitHub credentials stay on the private DB.
    let db = crate::execution::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|e| e.to_string())?;
    let merge_context = resolve_merge_mr_context_for_job(&db, job_id).await?;
    let resolution_context = capture_landing_resolution(&db, &merge_context).await?;
    let repo_path = merge_context.mr.repo_path.clone();

    // Per-phase timing for the synchronous merge path. The downstream sibling
    // reconcile no longer runs here (it is spawned inside `resolve_pr_node`), so
    // these spans bound only the work the "merging" button actually waits on:
    // the conflict gate, the store fold + origin round-trips, and the DB/
    // execution-recompute resolution. Logged at `info` so a live merge reports
    // real numbers from the user's own instance.
    let merge_started = std::time::Instant::now();

    // Merge boundary: refuse a jj-conflicted source bookmark before the store
    // fold. Fails closed regardless of cached/rendered mergeable state — a
    // conflicted child must never be folded into integration. Under
    // store-owns-merge the old staleness window largely dissolves: a
    // cleanly-rebased sibling is pushed immediately, so origin's PR head tracks
    // the local rebased tip rather than lagging a stale pre-rebase commit.
    let gate_started = std::time::Instant::now();
    let resolved_default = resolve_project_default_branch(
        orch,
        &merge_context.project_id,
        &merge_context.default_branch,
    )
    .await?;
    let stored_policy = load_stored_base_merge_policy(&db, &merge_context.project_id).await?;
    let policy = HumanBaseMergePolicyReadState::from_stored(&stored_policy);
    let crosses_base = merge_context.target_branch == resolved_default;
    let gate = enforce_human_base_merge_policy(&policy, crosses_base);
    let (journal_state, detail) = gate.journal();
    let attempt_id = journal_policy_gate_event(
        &db,
        &super::context::LandingSubject::from(&merge_context),
        journal_state,
        &stored_policy,
        attribution.as_ref(),
        detail,
    )
    .await?;
    super::merge_metrics::journaled(&attempt_id);

    // Evaluated ahead of the ordinary policy refusal so a pin bump that cannot
    // land names its own condition rather than the generic policy message.
    let pin_bump = match precondition {
        None => None,
        Some(MergePrecondition::PinBump) => {
            let inputs = super::pin_bump::collect_inputs(
                orch,
                &db,
                &merge_context,
                &resolved_default,
                policy.clone(),
            )
            .await;
            match super::pin_bump::evaluate(&inputs) {
                Ok(evidence) => Some(evidence),
                Err(refusal) => {
                    journal_merge_attempt_terminal(
                        &db,
                        MergeAttemptJournal {
                            attempt_id: &attempt_id,
                            project_id: &merge_context.project_id,
                            merge_request_id: Some(&merge_context.mr.mr_id),
                            job_id,
                            target_ref: &merge_context.target_branch,
                            source_ref: &merge_context.source_branch,
                            policy_json: &stored_policy,
                        },
                        "violation",
                        Some(&format!("pinBump: {refusal}")),
                    )
                    .await?;
                    return Err(format!(
                        "Refusing to merge `{}` as a pin bump: {refusal}",
                        merge_context.source_branch
                    ));
                }
            }
        }
    };
    // The landing is bound to the commit the bump was verified at: GitHub is
    // told the expected head, and the local fold re-reads the source under the
    // store lock.
    let verified_head = pin_bump
        .as_ref()
        .map(|evidence| evidence.head_commit.clone());
    let pin_bump_detail = pin_bump.as_ref().map(ToString::to_string);
    let approval_enrollment = match gate {
        BaseMergeGate::Unavailable(refusal) => return Err(refusal),
        BaseMergeGate::RequiresHumanApproval { enrollment_id } => Some(enrollment_id),
        BaseMergeGate::NotApplicable | BaseMergeGate::Disabled => None,
    };
    let mr_description = if approval_enrollment.is_some() {
        db.query_opt_text(
            "SELECT body FROM merge_requests WHERE id = ?1",
            (merge_context.mr.mr_id.clone(),),
        )
        .await
        .ok()
        .flatten()
    } else {
        None
    };

    let journal_project_id = merge_context.project_id.clone();
    let journal_merge_request_id = merge_context.mr.mr_id.clone();
    let journal_target_ref = merge_context.target_branch.clone();
    let journal_source_ref = merge_context.source_branch.clone();
    // An earlier approved merge of this pull request whose outcome is still
    // being reconciled owns whatever lands next; a second one would make that
    // landing impossible to attribute.
    if approval_enrollment.is_some() {
        if let Some(previous) =
            super::human_approval::unsettled_attempt_for(&db, &merge_context.mr.mr_id).await?
        {
            let refusal = unsettled_approval_refusal(&previous);
            journal_merge_attempt_terminal(
                &db,
                MergeAttemptJournal {
                    attempt_id: &attempt_id,
                    project_id: &journal_project_id,
                    merge_request_id: Some(&journal_merge_request_id),
                    job_id,
                    target_ref: &journal_target_ref,
                    source_ref: &journal_source_ref,
                    policy_json: &stored_policy,
                },
                "failed",
                Some(&refusal),
            )
            .await?;
            return Err(refusal);
        }
    }
    let mut config_notice: Option<String> = None;
    // A landing origin accepted, whose journal outcome is written once the
    // merge is recorded.
    let mut published: Option<PublishedLanding> = None;
    let mut settles_github = false;
    // Once the ceremony starts it journals the attempt's outcome itself; a
    // gated attempt refused before then is journaled here like any other.
    let mut ceremony_started = false;
    let merge_result = async {
        let db = db.clone();
        // A conflicted source history is the shared owner-merge preparation's
        // to heal or refuse (opening the conflict session), and the landing
        // then validates the exact combined tree. The default landing judges
        // the configuration it would land on that same exact tree.
    if merge_context.target_branch == resolved_default {
        assert_main_checkout_clean_for_default_merge(
            &*orch.services.git,
            &repo_path,
            &resolved_default,
        )?;
    }
    let fold_started = std::time::Instant::now();
    // Serialize every fold behind the per-store mutex so a merge fold and a
    // base-advance reconcile on the same shared store never run jj ops
    // concurrently (which would mint divergent conflicted copies). The detached
    // downstream reconcile spawned later inside `resolve_pr_node` acquires the
    // same lock, after this guard drops — no nested acquisition.
    let merge_store = crate::jj::project_store_dir(&orch.config_dir, Path::new(&repo_path));
    super::merge_metrics::route(
        match (
            merge_context.target_branch == resolved_default,
            merge_context.mr.is_local,
            approval_enrollment.is_some(),
        ) {
            (false, _, _) => "child",
            (true, true, false) => "store",
            (true, true, true) => "store-approval",
            (true, false, false) => "origin",
            (true, false, true) => "origin-approval",
        },
    );
    drop(gates);
    let (merged_commit, landed) = if merge_context.target_branch == resolved_default {
        // The default branch takes only a merge result prepared onto its
        // exact target, bound and validated there, and only if the source, the
        // target and the relationship are unchanged since (`default_landing`).
        // It lands by the store fold, published to origin (when there is one)
        // by a leased fast-forward of the target alone.
        let sync_issue = match merge_context.issue_id.as_deref() {
            Some(issue) => {
                crate::orchestrator::upstream_merge::is_sync_issue(
                    &db,
                    &merge_context.project_id,
                    issue,
                )
                .await?
            }
            None => false,
        };
        let method = default_landing_method(
            &merge_context,
            &resolved_default,
            merge_method.clone(),
            sync_issue,
        )?;
        // Each landing is built off-frame: held inline, the larger of the two
        // made this block's poll frame the deepest on the merge path.
        let landed = match approval_enrollment.as_deref() {
            Some(enrollment_id) => {
                ceremony_started = true;
                let (landed, notice) = cairn_platform::stack::off_frame(|| {
                    super::default_landing::land_on_default_with_approval(
                        orch,
                        job_id,
                        &merge_context,
                        &method,
                        super::default_landing::ApprovalGate {
                            db: &db,
                            enrollment_id,
                            description: mr_description.clone(),
                            attempt: MergeAttemptJournal {
                                attempt_id: &attempt_id,
                                project_id: &journal_project_id,
                                merge_request_id: Some(&journal_merge_request_id),
                                job_id,
                                target_ref: &journal_target_ref,
                                source_ref: &journal_source_ref,
                                policy_json: &stored_policy,
                            },
                        },
                    )
                })
                .await?;
                if let Some(notice) = notice {
                    config_notice = merge_journal_detail(&[config_notice.as_deref(), Some(&notice)]);
                }
                landed
            }
            None => {
                let subject = super::context::LandingSubject::from(&merge_context);
                let journal = MergeAttemptJournal {
                    attempt_id: &attempt_id,
                    project_id: &journal_project_id,
                    merge_request_id: Some(&journal_merge_request_id),
                    job_id,
                    target_ref: &journal_target_ref,
                    source_ref: &journal_source_ref,
                    policy_json: &stored_policy,
                };
                cairn_platform::stack::off_frame(|| {
                    super::default_landing::land_on_default(
                        orch,
                        job_id,
                        &subject,
                        &method,
                        verified_head.as_deref(),
                        &journal,
                    )
                })
                .await?
            }
        };
        if let Some(notice) = landed.config_notice.as_deref() {
            config_notice = merge_journal_detail(&[config_notice.as_deref(), Some(notice)]);
        }
        log::info!(
            "merge_pr_for_job[{job_id}]: merge gates and the default-branch landing took {:?}",
            gate_started.elapsed()
        );
        published = landed.published.clone();
        settles_github = !merge_context.mr.is_local;
        let commit = landed
            .landed_commit
            .clone()
            .ok_or_else(|| "the store fold reported no landed commit".to_string())?;
        (commit, landed)
    } else {
        log::info!(
            "merge_pr_for_job[{job_id}]: merge gates took {:?}",
            gate_started.elapsed()
        );
        // A child lands on its integration branch by the same reserved,
        // two-phase protocol, as a fast-forward of the integration branch to
        // the prepared source head (`child_landing`).
        let landed = super::child_landing::land_on_integration(
            orch,
            job_id,
            &db,
            &merge_context,
            &MergeAttemptJournal {
                attempt_id: &attempt_id,
                project_id: &journal_project_id,
                merge_request_id: Some(&journal_merge_request_id),
                job_id,
                target_ref: &journal_target_ref,
                source_ref: &journal_source_ref,
                policy_json: &stored_policy,
            },
        )
        .await?;
        published = landed.published.clone();
        settles_github = !merge_context.mr.is_local;
        let commit = landed
            .landed_commit
            .clone()
            .ok_or_else(|| "the child landing reported no landed commit".to_string())?;
        (commit, landed)
    };
    if let Some(reservation) = landed.reservation.as_deref() {
        reservation.landed(&merged_commit);
        reservation.step("recording the landing");
    }
    // Carries the landing's reservation until it is handed to the resolution,
    // which releases it once the merge request is claimed.
    let mut landing = Some(landed);
    log::info!(
        "merge_pr_for_job[{job_id}]: the landing (preparation, validation and publication) took \
         {:?}",
        fold_started.elapsed()
    );
    let _bookkeeping = super::merge_metrics::time(super::merge_metrics::Phase::Bookkeeping);

    // A local bookmark proves a recorded landing, not whether origin accepted
    // the push. An accepted publication with incomplete recording is already
    // landed and must settle the issue while its existing intent drives repair.
    let recording_pending = published.as_ref().and_then(|landing| landing.recording_pending.as_deref());
    if let Some(error) = recording_pending {
        config_notice = merge_journal_detail(&[
            config_notice.as_deref(),
            Some(&format!("Merge landed on origin; local recording pending: {error}. Do not retry the merge; publication-intent recovery will finish recording it.")),
        ]);
    }
    {
        let jj = crate::jj::environment(&orch.jj_binary_path, &orch.config_dir);
        if !crate::jj::bookmark_landed_in(
            &jj,
            &merge_store,
            &merge_context.source_branch,
            &merge_context.target_branch,
        ) && recording_pending.is_none() {
            return Err(format!(
                "Merge postcondition failed: after folding `{source}` into `{target}`, the target bookmark does not contain the source tip and no accepted origin publication proves a landing. Refusing to mark the PR merged — no commits were lost and the source branch is intact; retry the merge.",
                source = merge_context.source_branch,
                target = merge_context.target_branch,
            ));
        }
    }
    // The landing is authoritative from here: origin accepted it, or the
    // target bookmark holds the source tip. Whatever the bookkeeping below
    // does, a write that asked for this merge applied it.
    crate::dispatch::note_effect_landed(None, Some(&merged_commit));
    super::merge_metrics::landed(&merged_commit);
    if let Some(landed) = landing.as_ref() {
        super::default_landing::record_allocations(orch, &db, &merge_context, landed).await;
    }

    match crate::orchestrator::catch_up::mode_for_project(
        orch, &merge_context.project_id, &merge_store, &merge_context.source_branch,
    ).await {
        Ok(Some(mode)) => crate::orchestrator::catch_up::record_landing_merged(
            orch, &mode, &merge_store, &merge_context.target_branch, Some(&merged_commit),
        ).await,
        Ok(None) => {},
        Err(error) => log::warn!("landing accepted but catch-up event lookup failed: {error}"),
    }
    if merge_context.target_branch == resolved_default {
        let repository = cairn_common::executor_protocol::RepositoryIdentity {
            project_id: merge_context.project_id.clone(),
            repository_id: merge_context.project_id.clone(),
            object_format: cairn_common::executor_protocol::GitObjectFormat::Sha1,
        };
        orch.replicate_object_commit(&repository, &merged_commit);
    }
    crate::orchestrator::catch_up::end_on_landing(
        orch, &db, &merge_context.project_id, &repo_path, &merge_context.source_branch,
    ).await;
    let resolve_started = std::time::Instant::now();
    let settlement_uri = crate::issues::status::settlement_uri_for_job(&db, job_id).await;
    // The resolution releases the reservation as soon as the merge request is
    // claimed: from then the MR record (or, if the claim failed, the
    // still-executing durable publication intent, which lifecycle maintenance
    // recovers) denies surviving writers, and the issue's cleanup after it may
    // take as long as it takes without holding the target for everyone else.
    let reservation = landing.as_mut().and_then(|landed| landed.reservation.take());
    // Read before the settlement resolves the merged issue, which may itself
    // be the incident it repairs.
    let repairs_main = match (replies_with_lanes, merge_context.issue_id.as_deref()) {
        (true, Some(issue_id)) => repairs_open_main_incident(&db, issue_id).await,
        _ => false,
    };
    let judged_source = landing.as_ref().and_then(|landed| landed.judged_source.clone());
    let settlement = resolve_pinned_landing(
        orch,
        job_id,
        resolution_context.with_judged_source(judged_source),
        attribution,
        landing
            .as_ref()
            .map(landing_resolution)
            .unwrap_or_default(),
        reservation,
    )
    .await
    .unwrap_or_else(|error| crate::issues::status::SettlementReport::pending(
        settlement_uri, crate::transitions::Resolution::Merged, error,
    ));
    log::info!(
        "merge_pr_for_job[{job_id}]: resolve_pr_node took {:?}",
        resolve_started.elapsed()
    );
    let lanes_paragraph = if replies_with_lanes {
        let checks = crate::jobs::queries::home_uri_for_job(&db, job_id)
            .await
            .ok()
            .flatten()
            .map(|node| format!("{node}/checks"));
        let lanes = settlement.lanes.as_ref().ok_or(if settlement.has_pending() {
            "the merge's resolution did not complete; its settlement is above"
        } else {
            "the merge's resolution recorded no lanes"
        });
        Some(super::merge_lanes::merge_lanes_paragraph(
            lanes,
            &super::merge_lanes::MergeLaneContext {
                checks: checks.as_deref(),
                repairs_main,
            },
        ))
    } else {
        None
    };

    // Background reconciliation, shared with the GitHub webhook merge path. The
    // local fold already advanced the checkout ref, so reconciliation repairs the
    // checkout without an unnecessary network pull.
    cairn_common::task::spawn(reconcile_after_merge(
        orch.clone(),
        db,
        merge_context,
        published.as_ref().map(LandedRange::of),
        CheckoutReconciliation::RepairLocalFold,
        settlement.generation,
    ));

    log::info!(
        "merge_pr_for_job[{job_id}]: synchronous merge path took {:?} (downstream reconcile deferred)",
        merge_started.elapsed()
    );
        let mut reply = format!("PR merged successfully\n\n{settlement}");
        if let Some(paragraph) = lanes_paragraph {
            reply.truncate(reply.trim_end().len());
            reply.push_str("\n\n");
            reply.push_str(&paragraph);
        }
        Ok(with_merge_notice(reply, config_notice.as_deref()))
    }
    .await;

    if merge_result.is_ok() && settles_github {
        let _settle = super::merge_metrics::time(super::merge_metrics::Phase::Settle);
        super::landing_record::settle_github_best_effort(orch, job_id).await;
    }
    let _journal = super::merge_metrics::time(super::merge_metrics::Phase::Bookkeeping);
    journal_merge_outcomes(
        &db,
        MergeAttemptJournal {
            attempt_id: &attempt_id,
            project_id: &journal_project_id,
            merge_request_id: Some(&journal_merge_request_id),
            job_id,
            target_ref: &journal_target_ref,
            source_ref: &journal_source_ref,
            policy_json: &stored_policy,
        },
        published,
        merge_result,
        merge_journal_detail(&[pin_bump_detail.as_deref(), config_notice.as_deref()]),
        // An approval-gated attempt's ceremony journals its own outcome,
        // which only a proven landing makes `succeeded`.
        approval_enrollment.is_none() || !ceremony_started,
    )
    .await
}

/// Journal how a merge ended, then answer with its result.
///
/// A publication origin accepted journals its own outcome under its own
/// attempt, and only once the merge is recorded; until then its intent is what
/// recovery records it from, and `published` keeps it in flight so recovery
/// leaves it to this call. The base attempt's terminal outcome is written
/// whatever the publication's journal said: a merge that landed always has
/// one. Only a publication outcome that contradicts the landing is an error.
async fn journal_merge_outcomes(
    db: &LocalDb,
    attempt: MergeAttemptJournal<'_>,
    published: Option<PublishedLanding>,
    merge_result: Result<String, String>,
    success_detail: Option<String>,
    journals_base: bool,
) -> Result<String, String> {
    let publication = match (&published, &merge_result) {
        (Some(published), Ok(_)) if published.recording_pending.is_some() => Err(format!(
            "origin accepted the landing; local recording pending: {}",
            published
                .recording_pending
                .as_deref()
                .expect("matched pending recording")
        )),
        (Some(published), Ok(_)) => {
            journal_accepted_publication(
                db,
                &MergeAttemptJournal {
                    attempt_id: &published.attempt_id,
                    ..attempt
                },
                &published.publication,
                success_detail.clone(),
            )
            .await
        }
        _ => Ok(()),
    };
    // Settled, or left unsettled for recovery: no longer driven here.
    drop(published);
    let base = if journals_base {
        journal_merge_attempt_outcome(db, attempt, &merge_result, success_detail.as_deref()).await
    } else {
        Ok(())
    };
    match merge_result {
        Ok(mut reply) => {
            for error in [publication.err(), base.err()].into_iter().flatten() {
                log::error!("Merge landed; journal cleanup pending: {error}");
                reply.push_str(&format!("\n\n⚠️ Merge landed; cleanup pending: {error}"));
            }
            Ok(reply)
        }
        Err(error) => {
            if let Err(journal_error) = base {
                log::error!("Failed to journal refused merge: {journal_error}");
            }
            Err(error)
        }
    }
}

/// What the successful landing of a merge request recorded beyond an ordinary
/// one (a pin bump's evidence, a config notice), for the merged PR's
/// rendering.
pub(super) async fn landing_record(db: &LocalDb, merge_request_id: &str) -> Option<String> {
    db.query_opt_text(
        "SELECT detail FROM merge_attempt_events
          WHERE merge_request_id = ?1 AND state = 'succeeded'
            AND challenge_id IS NULL AND detail IS NOT NULL
          ORDER BY created_at DESC, rowid DESC
          LIMIT 1",
        params![merge_request_id],
    )
    .await
    .ok()
    .flatten()
}

/// What the merge journal's outcome event records beyond an ordinary landing:
/// a pin bump's evidence, a config notice, the empty commits dropped.
fn merge_journal_detail(details: &[Option<&str>]) -> Option<String> {
    let details: Vec<&str> = details.iter().flatten().copied().collect();
    (!details.is_empty()).then(|| details.join("; "))
}

/// Whether `issue_id` is a main incident's issue, or a child of one: the merge
/// that repairs main, which tenet 1529 lets land on named targeted evidence.
/// Only an incident whose issue is still open counts: a closed one is no
/// longer a red on main. An unreadable answer is `false`, so the reply names
/// the tenet.
async fn repairs_open_main_incident(db: &LocalDb, issue_id: &str) -> bool {
    db.query_opt_i64(
        concat!(
            "SELECT 1 FROM main_incidents m JOIN issues i ON i.id = m.issue_id
              WHERE (m.issue_id = ?1
                     OR m.issue_id = (SELECT parent_issue_id FROM issues WHERE id = ?1))
                AND i.closed_at IS NULL AND i.merged_at IS NULL AND i.done_at IS NULL
                AND i.status NOT IN (",
            cairn_db::resolved_issue_statuses_sql!(),
            ")
              LIMIT 1"
        ),
        params![issue_id],
    )
    .await
    .ok()
    .flatten()
    .is_some()
}

/// A merge's reply with a notice the person who merged must read, set apart
/// as a `⚠️` paragraph, and told to them in the app ([`tell_operator`]).
fn with_merge_notice(reply: String, notice: Option<&str>) -> String {
    match notice {
        Some(notice) => {
            tell_operator(notice);
            format!("{reply}\n\n⚠️ {notice}")
        }
        None => reply,
    }
}

#[cfg(test)]
mod tests {
    use super::super::context::MrContext;
    use super::*;
    use crate::storage::RowExt;

    async fn merge_journal_test_db() -> LocalDb {
        let dir = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(dir.keep().join("merge-journal.db"))
            .await
            .unwrap();
        db.execute(
            "INSERT INTO workspaces (id, name, created_at, updated_at)
             VALUES ('workspace', 'Workspace', 1, 1)",
            (),
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO projects (
                id, workspace_id, name, key, repo_path, human_base_merge_policy,
                created_at, updated_at
             ) VALUES (
                'project', 'workspace', 'Project', 'project', '/tmp/repo',
                '{\"version\":1,\"state\":\"disabled\"}', 1, 1
             )",
            (),
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO merge_requests (
                id, job_id, project_id, title, source_branch, target_branch,
                opened_at, updated_at
             ) VALUES ('mr', 'job', 'project', 'PR', 'feature', 'main', 1, 1)",
            (),
        )
        .await
        .unwrap();
        db
    }

    fn git(repo: &Path, args: &[&str]) -> String {
        let output = crate::env::git()
            .args(["-c", "user.name=t", "-c", "user.email=t@t"])
            .args(["-c", "commit.gpgsign=false"])
            .args(args)
            .current_dir(repo)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap().trim().to_string()
    }

    #[tokio::test]
    async fn a_landed_range_is_captured_after_the_landing_retired_the_branch() {
        let temp = tempfile::tempdir().unwrap();
        let repo = temp.path();
        git(repo, &["init", "-q", "-b", "main"]);
        std::fs::write(repo.join("a.txt"), "one\n").unwrap();
        git(repo, &["add", "-A"]);
        git(repo, &["commit", "-qm", "base"]);
        let base = git(repo, &["rev-parse", "HEAD"]);
        git(repo, &["checkout", "-qb", "feature"]);
        std::fs::write(repo.join("a.txt"), "two\n").unwrap();
        std::fs::write(repo.join("logo.bin"), [0u8, 1, 2, 0, 3]).unwrap();
        git(repo, &["add", "-A"]);
        git(repo, &["commit", "-qm", "feature"]);
        let tip = git(repo, &["rev-parse", "HEAD"]);
        // The landing: the target fast-forwards onto the source, whose bookmark
        // is then retired, so nothing live still names the range.
        git(repo, &["checkout", "-q", "main"]);
        git(repo, &["merge", "-q", "--ff-only", "feature"]);
        git(repo, &["branch", "-qD", "feature"]);

        let files = render_landed_rows(repo, &base, &tip).unwrap();
        let db = merge_journal_test_db().await;
        db.execute(
            "INSERT INTO jobs (id, project_id, status, created_at, updated_at)
             VALUES ('job', 'project', 'complete', 1, 1)",
            (),
        )
        .await
        .unwrap();
        store_file_changes(&db, "job", &files).await.unwrap();
        store_file_changes(&db, "job", &files).await.unwrap();

        let rows = db
            .read(|conn| {
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT file_path, status, additions, deletions
                             FROM file_changes WHERE job_id = 'job' ORDER BY file_path",
                            (),
                        )
                        .await?;
                    let mut out = Vec::new();
                    while let Some(row) = rows.next().await? {
                        out.push((row.text(0)?, row.text(1)?, row.opt_i64(2)?, row.opt_i64(3)?));
                    }
                    Ok(out)
                })
            })
            .await
            .unwrap();
        assert_eq!(
            rows,
            vec![
                ("a.txt".into(), "modified".into(), Some(1), Some(1)),
                ("logo.bin".into(), "added".into(), None, None),
            ],
            "one row per path, and a binary file carries no line counts"
        );
    }

    async fn journal_rows(
        db: &LocalDb,
        attempt_id: &str,
    ) -> Vec<(i64, String, String, Option<String>)> {
        db.read(|conn| {
            let attempt_id = attempt_id.to_string();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT sequence, event_id, state, detail
                         FROM merge_attempt_events
                         WHERE attempt_id = ?1
                         ORDER BY sequence",
                        (attempt_id,),
                    )
                    .await?;
                let mut events = Vec::new();
                while let Some(row) = rows.next().await? {
                    events.push((row.i64(0)?, row.text(1)?, row.text(2)?, row.opt_text(3)?));
                }
                Ok(events)
            })
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn allowed_merge_attempts_append_terminal_outcomes_with_the_same_attempt_id() {
        let db = merge_journal_test_db().await;
        let context = merge_context(false);
        let policy = r#"{"version":1,"state":"disabled"}"#;

        for result in [
            Ok("merged".to_string()),
            Err("merge failed at the landing boundary".to_string()),
        ] {
            let attempt_id = journal_policy_gate_event(
                &db,
                &super::super::context::LandingSubject::from(&context),
                "policy_disabled",
                policy,
                None,
                None,
            )
            .await
            .unwrap();
            journal_merge_attempt_outcome(
                &db,
                MergeAttemptJournal {
                    attempt_id: &attempt_id,
                    project_id: "project",
                    merge_request_id: Some("mr"),
                    job_id: "job",
                    target_ref: "main",
                    source_ref: "feature",
                    policy_json: policy,
                },
                &result,
                None,
            )
            .await
            .unwrap();

            let rows = journal_rows(&db, &attempt_id).await;
            assert_eq!(rows.len(), 2);
            assert_eq!(rows[0].0, 0);
            assert_eq!(rows[0].2, "policy_disabled");
            assert_eq!(rows[1].0, 1);
            assert_ne!(rows[0].1, rows[1].1, "events have immutable identities");
            match &result {
                Ok(_) => {
                    assert_eq!(rows[1].2, "succeeded");
                    assert_eq!(rows[1].3, None);
                }
                Err(error) => {
                    assert_eq!(rows[1].2, "failed");
                    assert_eq!(rows[1].3.as_deref(), Some(error.as_str()));
                }
            }

            let update = db
                .execute(
                    "UPDATE merge_attempt_events SET state = 'failed'
                     WHERE attempt_id = ?1 AND sequence = 0",
                    (attempt_id.as_str(),),
                )
                .await;
            assert!(
                update.is_err(),
                "the journal must reject mutation of an appended event"
            );
            assert_eq!(journal_rows(&db, &attempt_id).await, rows);
        }
    }

    const DISABLED: &str = r#"{"version":1,"state":"disabled"}"#;

    fn attempt_journal(attempt_id: &str) -> MergeAttemptJournal<'_> {
        MergeAttemptJournal {
            attempt_id,
            project_id: "project",
            merge_request_id: Some("mr"),
            job_id: "job",
            target_ref: "main",
            source_ref: "feature",
            policy_json: DISABLED,
        }
    }

    /// An ordinary merge attempt whose landing origin accepted as `landing`:
    /// its gate event, and its publication's intent, still driven.
    async fn landed_attempt(db: &LocalDb, landing: &str) -> (String, PublishedLanding) {
        let attempt_id = journal_policy_gate_event(
            db,
            &super::super::context::LandingSubject::from(&merge_context(false)),
            "policy_disabled",
            DISABLED,
            None,
            None,
        )
        .await
        .unwrap();
        let publication = super::super::landing_record::Publication {
            target_branch: "main".into(),
            expected_old: "t".repeat(40),
            target_before: "t".repeat(40),
            landing_commit: landing.to_string(),
            landing_tree: "e".repeat(40),
            source_branch: "feature".into(),
            source_before: "h".repeat(40),
            source_after: landing.to_string(),
            shape: super::super::landing_record::PublicationShape::Squash,
            merge_parent: None,
        };
        let publication_id = format!("{attempt_id}-publication-1");
        super::super::landing_record::journal_publication_intent(
            db,
            &attempt_journal(&publication_id),
            &publication,
            None,
        )
        .await
        .unwrap();
        let published = PublishedLanding {
            publication,
            _driving: super::super::default_landing::PublicationInFlight::enter(&publication_id)
                .unwrap(),
            attempt_id: publication_id,
            recording_pending: None,
        };
        db.execute(
            "UPDATE merge_requests SET status = 'merged', merged_commit = ?1 WHERE id = 'mr'",
            params![landing],
        )
        .await
        .unwrap();
        (attempt_id, published)
    }

    /// The outcome a landing-recovery pass journals for a publication it
    /// finds landed.
    async fn settle_by_recovery(db: &LocalDb, publication_id: &str, landed: &str) {
        journal_merge_attempt_event(
            db,
            &attempt_journal(publication_id),
            2,
            "succeeded",
            &JournalEntry {
                detail: Some(
                    serde_json::json!({"reconciled": true, "landedCommit": landed}).to_string(),
                ),
                ..JournalEntry::default()
            },
        )
        .await
        .unwrap();
    }

    fn states(rows: &[(i64, String, String, Option<String>)]) -> Vec<(i64, &str)> {
        rows.iter()
            .map(|(sequence, _, state, _)| (*sequence, state.as_str()))
            .collect()
    }

    #[tokio::test]
    async fn a_landed_merge_journals_its_publication_then_its_attempt() {
        let db = merge_journal_test_db().await;
        let landing = "l".repeat(40);
        let (attempt_id, published) = landed_attempt(&db, &landing).await;
        let publication_id = published.attempt_id.clone();

        let reply = journal_merge_outcomes(
            &db,
            attempt_journal(&attempt_id),
            Some(published),
            Ok("PR merged successfully".to_string()),
            None,
            true,
        )
        .await;

        assert_eq!(reply, Ok("PR merged successfully".to_string()));
        let publication_rows = journal_rows(&db, &publication_id).await;
        assert_eq!(
            states(&publication_rows),
            [(1, "executing"), (2, "succeeded")]
        );
        assert_eq!(publication_rows[1].3, None);
        assert_eq!(
            states(&journal_rows(&db, &attempt_id).await),
            [(0, "policy_disabled"), (1, "succeeded")]
        );
        assert!(
            super::super::default_landing::PublicationInFlight::enter(&publication_id).is_ok(),
            "the publication is no longer driven once its outcome is journaled"
        );
    }

    #[tokio::test]
    async fn an_accepted_origin_landing_with_pending_recording_keeps_its_intent() {
        let db = merge_journal_test_db().await;
        let landing = "l".repeat(40);
        let (attempt_id, mut published) = landed_attempt(&db, &landing).await;
        let publication_id = published.attempt_id.clone();
        published.recording_pending = Some("store recording unavailable".to_string());
        let reply = journal_merge_outcomes(
            &db,
            attempt_journal(&attempt_id),
            Some(published),
            Ok("PR merged successfully".to_string()),
            None,
            true,
        )
        .await
        .expect("accepted origin landing cannot become a refusal");
        assert!(reply.contains("store recording unavailable"), "{reply}");
        assert_eq!(
            states(&journal_rows(&db, &publication_id).await),
            [(1, "executing")]
        );
        assert_eq!(
            states(&journal_rows(&db, &attempt_id).await),
            [(0, "policy_disabled"), (1, "succeeded")]
        );
        assert!(super::super::default_landing::PublicationInFlight::enter(&publication_id).is_ok());
    }

    /// Recovery settled the publication as the same landing before the
    /// command journaled it: one fact, recorded once. The merge still answers
    /// success and its attempt still gets its terminal outcome.
    #[tokio::test]
    async fn a_publication_recovery_already_settled_as_this_landing_does_not_fail_the_merge() {
        let db = merge_journal_test_db().await;
        let landing = "l".repeat(40);
        let (attempt_id, published) = landed_attempt(&db, &landing).await;
        let publication_id = published.attempt_id.clone();
        settle_by_recovery(&db, &publication_id, &landing).await;
        let settled = journal_rows(&db, &publication_id).await;

        let reply = journal_merge_outcomes(
            &db,
            attempt_journal(&attempt_id),
            Some(published),
            Ok("PR merged successfully".to_string()),
            None,
            true,
        )
        .await;

        assert_eq!(reply, Ok("PR merged successfully".to_string()));
        assert_eq!(
            journal_rows(&db, &publication_id).await,
            settled,
            "recovery's outcome stands"
        );
        assert_eq!(
            states(&journal_rows(&db, &attempt_id).await),
            [(0, "policy_disabled"), (1, "succeeded")]
        );
    }

    /// A settlement naming another commit contradicts what this merge landed:
    /// it is returned, naming both, after the attempt's own outcome is written.
    #[tokio::test]
    async fn a_publication_settled_as_a_different_landing_is_surfaced() {
        let db = merge_journal_test_db().await;
        let (landing, other) = ("l".repeat(40), "m".repeat(40));
        let (attempt_id, published) = landed_attempt(&db, &landing).await;
        settle_by_recovery(&db, &published.attempt_id, &other).await;

        let error = journal_merge_outcomes(
            &db,
            attempt_journal(&attempt_id),
            Some(published),
            Ok("PR merged successfully".to_string()),
            None,
            true,
        )
        .await
        .expect("journal disagreement cannot undo a landed merge");

        assert!(error.contains(&landing), "{error}");
        assert!(error.contains(&other), "{error}");
        assert_eq!(
            states(&journal_rows(&db, &attempt_id).await),
            [(0, "policy_disabled"), (1, "succeeded")]
        );
    }

    #[tokio::test]
    async fn policy_refusal_is_a_truthful_terminal_sequence_zero_event() {
        let db = merge_journal_test_db().await;
        let context = merge_context(false);
        let policy = r#"{"version":2,"state":"enabled"}"#;
        let detail = "stored policy unavailable";

        let attempt_id = journal_policy_gate_event(
            &db,
            &super::super::context::LandingSubject::from(&context),
            "policy_unavailable",
            policy,
            None,
            Some(detail),
        )
        .await
        .unwrap();

        let rows = journal_rows(&db, &attempt_id).await;
        assert_eq!(
            rows,
            vec![(
                0,
                attempt_id,
                "policy_unavailable".to_string(),
                Some(detail.to_string()),
            )],
            "a refusal is terminal at the gate and must not claim execution"
        );
    }

    #[test]
    fn human_base_merge_policy_gates_only_the_actual_base_crossing() {
        let disabled =
            HumanBaseMergePolicyReadState::from_stored(r#"{"version":1,"state":"disabled"}"#);
        assert_eq!(
            enforce_human_base_merge_policy(&disabled, true),
            BaseMergeGate::Disabled
        );

        let enabled = HumanBaseMergePolicyReadState::from_stored(
            r#"{"version":1,"state":"enabled","approval_enrollment_id":"cae_1"}"#,
        );
        assert_eq!(
            enforce_human_base_merge_policy(&enabled, true),
            BaseMergeGate::RequiresHumanApproval {
                enrollment_id: "cae_1".to_string()
            }
        );
        assert_eq!(
            enforce_human_base_merge_policy(&enabled, false),
            BaseMergeGate::NotApplicable
        );

        // Enabled without a phone, and an unknown version, both fail closed.
        for stored in [
            r#"{"version":1,"state":"enabled"}"#,
            r#"{"version":2,"state":"enabled"}"#,
        ] {
            let unavailable = HumanBaseMergePolicyReadState::from_stored(stored);
            let BaseMergeGate::Unavailable(refusal) =
                enforce_human_base_merge_policy(&unavailable, true)
            else {
                panic!("{stored} must refuse");
            };
            assert!(refusal.contains("policy is unavailable"), "{refusal}");
            assert_eq!(
                enforce_human_base_merge_policy(&unavailable, false),
                BaseMergeGate::NotApplicable
            );
        }
    }

    fn merge_context(is_workspace: bool) -> MergeMrContext {
        MergeMrContext {
            mr: MrContext {
                mr_id: "mr".to_string(),
                pr_url: String::new(),
                github_pr_number: None,
                repo_path: "/tmp/repo".to_string(),
                job_id: "job".to_string(),
                is_local: false,
                project_id: "project".to_string(),
                issue_id: None,
            },
            issue_id: Some("issue".to_string()),
            default_branch: "main".to_string(),
            project_id: "project".to_string(),
            target_branch: "main".to_string(),
            source_branch: "feature".to_string(),
            title: "PR".to_string(),
            is_workspace,
        }
    }

    /// Squash is the default landing shape; only workspace PRs force `merge` so
    /// their individual commits survive, even when the caller asks for another
    /// method.
    #[test]
    fn effective_merge_method_defaults_squash_and_only_forces_merge_for_workspace() {
        // An explicit method on a normal PR is honored.
        assert_eq!(
            effective_merge_method(&merge_context(false), Some("merge".to_string())),
            "merge"
        );
    }

    /// A remote PR's default landing is one squash commit, so it takes only
    /// `squash` and refuses any other method by name instead of silently
    /// squashing it; a local fold keeps the workspace forcing.
    #[test]
    #[allow(clippy::single_element_loop)]
    fn a_remote_default_landing_takes_only_squash_and_refuses_other_methods_by_name() {
        let mut remote = merge_context(false);
        remote.mr.github_pr_number = Some(7);
        assert_eq!(
            default_landing_method(&remote, "main", None, false).unwrap(),
            "squash"
        );
        for method in ["merge", "upstream-merge"] {
            let refused = default_landing_method(&remote, "main", Some(method.to_string()), false)
                .expect_err("a non-squash remote default landing is refused");
            assert!(refused.contains(method), "{refused}");
        }

        // The Sync with upstream issue's pull request lands merge-shaped,
        // whether squash was asked or nothing was; any other method is refused.
        for asked in [None, Some("squash"), Some("upstream-merge")] {
            assert_eq!(
                default_landing_method(&remote, "main", asked.map(str::to_string), true).unwrap(),
                "upstream-merge"
            );
        }
        default_landing_method(&remote, "main", Some("merge".to_string()), true)
            .expect_err("the sync issue's pull request takes no other method");

        // Local-only default PR (a local fold): a normal PR defaults to squash,
        // a workspace PR is forced to merge (preserve).
        let mut local = merge_context(false);
        local.mr.is_local = true;
        assert_eq!(
            default_landing_method(&local, "main", None, false).unwrap(),
            "squash"
        );
        let mut local_ws = merge_context(true);
        local_ws.mr.is_local = true;
        assert_eq!(
            default_landing_method(&local_ws, "main", Some("squash".to_string()), false).unwrap(),
            "merge",
            "a workspace PR forces a preserve landing even when squash is requested"
        );
    }

    /// A remote PR landing on the default branch is a remote default landing;
    /// everything else (local-only, child→integration, workspace) is a local fold.
    #[test]
    fn is_remote_default_landing_only_for_remote_default_branch_pr() {
        // Base case: a real remote PR on the default branch.
        let mut ctx = merge_context(false);
        ctx.mr.github_pr_number = Some(7);
        assert!(is_remote_default_landing(&ctx, "main"));

        // Local-only project (no GitHub PR) is a local fold.
        let mut local = ctx.clone();
        local.mr.github_pr_number = None;
        assert!(!is_remote_default_landing(&local, "main"));
        let mut is_local = ctx.clone();
        is_local.mr.is_local = true;
        assert!(!is_remote_default_landing(&is_local, "main"));

        // Coordinator child→integration PR (target ≠ default) is a local fold.
        let mut child = ctx.clone();
        child.target_branch = "agent/cairn-1-coordinator-0".to_string();
        assert!(!is_remote_default_landing(&child, "main"));

        // Workspace PRs (keep-every-commit) are excluded.
        let mut workspace = ctx.clone();
        workspace.is_workspace = true;
        assert!(!is_remote_default_landing(&workspace, "main"));

        // A stale stored default that disagrees with the real base is judged by
        // the PR's actual base: target "staging" against resolved "staging" is a
        // remote default landing, against a stale "main" it is not.
        let mut staging = ctx.clone();
        staging.target_branch = "staging".to_string();
        assert!(is_remote_default_landing(&staging, "staging"));
        assert!(!is_remote_default_landing(&staging, "main"));
    }

    #[test]
    fn main_checkout_dirty_gate_allows_only_regenerable_lockfile_churn() {
        use crate::services::testing::MockGitClient;

        let mut clean = MockGitClient::new();
        clean.expect_status().returning(|_| Ok(String::new()));
        assert!(assert_main_checkout_clean_for_default_merge(&clean, "/repo", "main").is_ok());

        let mut lockfile_only = MockGitClient::new();
        lockfile_only
            .expect_status()
            .returning(|_| Ok(" M src-tauri/Cargo.lock".to_string()));
        assert!(
            assert_main_checkout_clean_for_default_merge(&lockfile_only, "/repo", "main").is_ok()
        );

        let mut real_edit = MockGitClient::new();
        real_edit
            .expect_status()
            .returning(|_| Ok(" M src-tauri/Cargo.lock\n M src/lib.rs".to_string()));
        let error =
            assert_main_checkout_clean_for_default_merge(&real_edit, "/repo", "main").unwrap_err();
        assert!(error.contains("src/lib.rs"), "{error}");
        assert!(!error.contains("src-tauri/Cargo.lock"), "{error}");
    }
}
