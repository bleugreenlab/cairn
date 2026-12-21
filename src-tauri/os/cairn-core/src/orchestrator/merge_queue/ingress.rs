//! The harness's way into the queue (docs/checks.md, "Harness: check-in,
//! freeze and outcomes"): whether the queue is open to a project, the exact
//! head an issue may check in, the one transaction that checks it in, and
//! withdrawal by issue.

use std::collections::BTreeSet;
use std::path::Path;

use cairn_db::storage::merge_queue::{
    self as store, QueueEntry, VerifiedPrecondition, WithdrawReason, Withdrawal,
};
use cairn_db::storage::merge_queue_fixes::{self as fixes, FixState, Settlement};
use cairn_db::storage::pr_submissions::{self, Submission};
use cairn_db::storage::{DbError, LocalDb};

use super::check_in::{self, AuthorizedExactHead, CheckInOutcome};
use super::ports;
use crate::config::project_settings::MergeQueueSettings;
use crate::execution::review_verdicts::{self, Approval, RecipeReview};
use crate::orchestrator::Orchestrator;

/// The queue as it stands open to a project.
#[derive(Debug, Clone)]
pub struct OpenQueue {
    pub settings: MergeQueueSettings,
    /// The checks the queue runs itself for every candidate: a filer's
    /// check-in does not wait for them on the branch.
    pub queue_lanes: BTreeSet<String>,
}

/// The queue's configuration for `project_id` when it may take check-ins:
/// the project opted in at its default tip and every port is installed.
/// `Err` names why not; it is never a refusal to merge, only the answer that
/// merges land directly.
pub async fn queue_open(orch: &Orchestrator, project_id: &str) -> Result<OpenQueue, String> {
    let config = super::driver::config_at_tip(orch, project_id).await?;
    ports::capabilities(orch, &config.queue).map_err(|missing| {
        missing
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("; ")
    })?;
    Ok(OpenQueue {
        queue_lanes: config.queue_check_names(),
        settings: config.queue,
    })
}

#[derive(Debug)]
pub enum Authority {
    Approved(Approval),
    Reviewless { execution_id: String },
}

#[derive(Debug)]
pub struct Authorized {
    pub submission: Submission,
    pub authority: Authority,
}

impl Authorized {
    pub fn head(&self) -> &str {
        &self.submission.head.head_oid
    }

    pub fn approval(&self) -> Option<&Approval> {
        match &self.authority {
            Authority::Approved(approval) => Some(approval),
            Authority::Reviewless { .. } => None,
        }
    }

    pub fn merge_authorization(&self, requester: &str) -> String {
        match &self.authority {
            Authority::Approved(approval) => {
                format!("merge:{requester};{}", approval.verdict_ref())
            }
            Authority::Reviewless { execution_id } => {
                format!("merge:{requester};reviewless:{execution_id}")
            }
        }
    }
}

async fn store_dir(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
) -> Result<std::path::PathBuf, String> {
    let repo_path = db
        .query_opt_text(
            "SELECT repo_path FROM projects WHERE id = ?1",
            (project_id.to_string(),),
        )
        .await
        .map_err(|error| format!("the project is unreadable: {error}"))?
        .ok_or_else(|| format!("project {project_id} does not exist"))?;
    Ok(cairn_core_base::jj::project_store_dir(
        &orch.config_dir,
        Path::new(&repo_path),
    ))
}

pub async fn authorize(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    issue_id: &str,
) -> Result<Authorized, String> {
    let submission = pr_submissions::current_for_issue(db, issue_id)
        .await
        .map_err(|error| format!("the submitted head could not be read ({error})"))?
        .ok_or_else(|| {
            "no head of this change has been submitted for review; the producer writes \
             create-pr to submit its committed head"
                .to_string()
        })?;
    let head = &submission.head;
    let authority = match review_verdicts::recipe_review(db, &head.execution_id).await? {
        RecipeReview::Reviewless => Authority::Reviewless {
            execution_id: head.execution_id.clone(),
        },
        RecipeReview::NoSnapshot => {
            return Err("the submitting execution's recipe snapshot is missing".to_string())
        }
        RecipeReview::Reviewed | RecipeReview::Ambiguous => {
            let store = store_dir(orch, db, project_id).await?;
            Authority::Approved(
                review_verdicts::require_approval(
                    db,
                    &store,
                    &head.execution_id,
                    project_id,
                    &head.branch,
                    &head.head_oid,
                )
                .await?,
            )
        }
    };
    Ok(Authorized {
        submission,
        authority,
    })
}

/// Every `gate` lane at the authorized head passed, except the lanes the
/// queue runs itself (`queue_lanes`), which a check-in never waits for. The
/// one rule both an agent's merge and a repair's re-entry check in under.
pub async fn branch_gates_clear(
    orch: &Orchestrator,
    authorized: &Authorized,
    queue_lanes: &BTreeSet<String>,
) -> Result<(), String> {
    let head = authorized.head();
    let lanes = crate::execution::checks_status::node_check_statuses_at_head(
        orch,
        &authorized.submission.head.job_id,
        head,
    )
    .await
    .ok_or(
        "the check ledger could not be read, so the submitted head's gate checks are unproven",
    )?;
    let branch_lanes: Vec<_> = lanes
        .into_iter()
        .filter(|lane| !queue_lanes.contains(&lane.name))
        .collect();
    let refusals = crate::execution::checks_status::submitted_gate_refusals(&branch_lanes, head);
    if refusals.is_empty() {
        Ok(())
    } else {
        Err(refusals.join("; "))
    }
}

/// A fix re-entry: the ejected entry the repaired head follows.
#[derive(Debug, Clone)]
pub struct Reentry {
    pub ejected: QueueEntry,
}

/// Why a check-in transaction did not check the head in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Refused {
    /// The submission was superseded after it was authorized.
    Stale,
    Queue(check_in::CheckInRefusal),
}

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Stale => f.write_str(
                "the submitted head was superseded while it was being checked in; the \
                 producer's newest create-pr names the head to merge",
            ),
            Self::Queue(refusal) => refusal.fmt(f),
        }
    }
}

/// Check `authorized` in, in one transaction of the project's database: the
/// submission is re-read as current at its head, the entry is written, and a
/// re-entry settles its fix `reentered`. The seat release and branch freeze
/// are read off the entry, so they take effect with this commit. The driver is
/// woken after it.
pub async fn check_in_authorized(
    orch: &Orchestrator,
    db: &LocalDb,
    authorized: &Authorized,
    authorization_ref: String,
    reentry: Option<&Reentry>,
    precondition: Option<VerifiedPrecondition>,
) -> Result<CheckInOutcome, Refused> {
    let head = &authorized.submission.head;
    let exact = AuthorizedExactHead {
        project_id: head.project_id.clone(),
        issue_id: head.issue_id.clone(),
        branch: head.branch.clone(),
        head_sha: head.head_oid.clone(),
        // A project without an origin publishes nothing: the submission that
        // sealed the head is its publication.
        publication_id: authorized
            .submission
            .publish_attempt_id
            .clone()
            .unwrap_or_else(|| head.submission_id.clone()),
        execution_id: head.execution_id.clone(),
        node_id: head.node_id.clone(),
        authorization_ref,
        submission_id: Some(head.submission_id.clone()),
        reentry_of: reentry.map(|reentry| reentry.ejected.id.clone()),
        fix_round: reentry.map_or(0, |reentry| reentry.ejected.fix_round + 1),
        precondition,
    };
    let ejected_submission = reentry.and_then(|r| r.ejected.submission_id.clone());
    let now_ms = chrono::Utc::now().timestamp_millis();
    // Every refusal is decided by reads before anything is written, so a
    // refused transaction commits nothing.
    let written = {
        let _gate = orch
            .merge_queue_branch_gate(&head.project_id, &head.issue_id)
            .lock_owned()
            .await;
        let exact = exact.clone();
        db.write(move |conn| {
            let exact = exact.clone();
            let ejected_submission = ejected_submission.clone();
            Box::pin(async move {
                let submission = exact.submission_id.as_deref().unwrap_or_default();
                if !pr_submissions::is_current_conn(conn, submission, &exact.head_sha).await? {
                    return Ok(Err(Refused::Stale));
                }
                if exact.reentry_of.is_some() {
                    let mut binding = conn
                        .query(
                            "SELECT 1 FROM pr_submissions s
                               JOIN merge_requests mr ON mr.id = s.merge_request_id
                               LEFT JOIN pr_submissions ejected ON ejected.id = ?2
                              WHERE s.id = ?1 AND mr.job_id = s.job_id
                                AND mr.status = 'open' AND mr.source_branch = s.branch
                                AND mr.head_sha = s.head_oid
                                AND (?2 IS NULL OR ejected.merge_request_id = mr.id)",
                            cairn_db::turso::params![submission, ejected_submission.as_deref()],
                        )
                        .await?;
                    if binding.next().await?.is_none() {
                        return Ok(Err(Refused::Stale));
                    }
                }
                let outcome = match check_in::check_in(conn, &exact, now_ms).await {
                    Ok(outcome) => outcome,
                    Err(check_in::CheckInRefusal::Store(error)) => {
                        return Err(DbError::internal(error))
                    }
                    Err(refusal) => return Ok(Err(Refused::Queue(refusal))),
                };
                if let (Some(ejected), CheckInOutcome::Inserted { entry_id }) =
                    (exact.reentry_of.as_deref(), &outcome)
                {
                    fixes::settle_conn(
                        conn,
                        ejected,
                        &Settlement {
                            state: FixState::Reentered,
                            reason: None,
                            reentry_entry_id: Some(entry_id),
                            now_ms,
                        },
                    )
                    .await?;
                }
                Ok(Ok(outcome))
            })
        })
        .await
    };
    let outcome = written
        .map_err(|error| Refused::Queue(check_in::CheckInRefusal::Store(error.to_string())))??;
    check_in::after_check_in(orch, &exact, &outcome);
    Ok(outcome)
}

/// The reply an agent's merge gets once its head checked in.
pub fn checked_in_reply(outcome: &CheckInOutcome, head: &str) -> String {
    format!(
        "Checked in to the merge queue as entry `{}` at `{}`. The branch is frozen. The issue \
         resolves as merged when the queue lands it; you are told only if it is escalated.",
        outcome.entry_id(),
        &head[..head.len().min(12)]
    )
}

/// Which of the issue's active entry a withdrawal applies to.
#[derive(Debug, Clone, Copy)]
pub enum EntryMatch<'a> {
    /// Whatever the issue has checked in.
    Any,
    /// Only an entry of this branch: a superseded PR of the issue leaves the
    /// current one's entry alone.
    Branch(&'a str),
    /// Only an entry of this branch at another head than this one.
    MovedOff { branch: &'a str, head: &'a str },
}

impl EntryMatch<'_> {
    fn matches(&self, entry: &QueueEntry) -> bool {
        match self {
            Self::Any => true,
            Self::Branch(branch) => entry.branch == *branch,
            Self::MovedOff { branch, head } => entry.branch == *branch && entry.head_sha != *head,
        }
    }
}

pub async fn matching_active_entry(
    db: &LocalDb,
    project_id: &str,
    issue_id: &str,
    which: EntryMatch<'_>,
) -> Result<Option<QueueEntry>, String> {
    let entry = store::active_entry_for_issue(db, issue_id)
        .await
        .map_err(|error| format!("the merge queue is unreadable: {error}"))?;
    Ok(entry.filter(|entry| entry.project_id == project_id && which.matches(entry)))
}

/// Withdraw the issue's active entry, if it has one that `which` matches, for
/// `reason`. `Ok(None)` when nothing matching was checked in.
pub async fn withdraw_issue(
    orch: &Orchestrator,
    project_id: &str,
    issue_id: &str,
    which: EntryMatch<'_>,
    reason: WithdrawReason,
) -> Result<Option<Withdrawal>, String> {
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, project_id)
        .await
        .map_err(|error| format!("the project's database is unavailable: {error}"))?;
    let Some(entry) = matching_active_entry(&db, project_id, issue_id, which).await? else {
        return Ok(None);
    };
    let withdrawal = check_in::withdraw(orch, project_id, &entry.id, reason).await?;
    log::info!(
        "merge queue {project_id}: entry {} of issue {issue_id} withdrawn ({}): {withdrawal:?}",
        entry.id,
        reason.as_str()
    );
    Ok(Some(withdrawal))
}

/// [`withdraw_issue`] where nothing may be refused for it: an error is
/// logged, never returned.
pub async fn withdraw_issue_logged(
    orch: &Orchestrator,
    project_id: &str,
    issue_id: &str,
    which: EntryMatch<'_>,
    reason: WithdrawReason,
) -> Option<Withdrawal> {
    match withdraw_issue(orch, project_id, issue_id, which, reason).await {
        Ok(withdrawal) => withdrawal,
        Err(error) => {
            log::info!(
                "merge queue {project_id}: withdrawing issue {issue_id} ({}) failed: {error}",
                reason.as_str()
            );
            None
        }
    }
}

/// What closing an issue without merging owes the queue: its entry is
/// withdrawn and its open repair settled `withdrawn`. The issue's live work,
/// the repair's execution among it, is stopped by the resolution itself.
pub async fn withdraw_closed_issue(orch: &Orchestrator, db: &LocalDb, issue_id: &str) {
    let project_id = match db
        .query_opt_text(
            "SELECT project_id FROM issues WHERE id = ?1",
            (issue_id.to_string(),),
        )
        .await
    {
        Ok(Some(project_id)) => project_id,
        Ok(None) => return,
        Err(error) => {
            log::info!("merge queue: issue {issue_id}'s project is unreadable: {error}");
            return;
        }
    };
    withdraw_issue_logged(
        orch,
        &project_id,
        issue_id,
        EntryMatch::Any,
        WithdrawReason::IssueClosed,
    )
    .await;
    settle_open_fix(db, issue_id, FixState::Withdrawn, Some("issue_closed")).await;
}

/// The issue's open fix, settled with `state`: what closing the issue or PR,
/// or a landing, owes a repair in flight. Returns the settled row.
pub async fn settle_open_fix(
    db: &LocalDb,
    issue_id: &str,
    state: FixState,
    reason: Option<&str>,
) -> Option<fixes::QueueFix> {
    let now_ms = chrono::Utc::now().timestamp_millis();
    match fixes::settle_open_for_issue(db, issue_id, state, reason, now_ms).await {
        Ok(settled) => settled,
        Err(error) => {
            log::info!("merge queue: settling issue {issue_id}'s open fix failed: {error}");
            None
        }
    }
}
