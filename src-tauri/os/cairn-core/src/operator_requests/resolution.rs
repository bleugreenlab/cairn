//! The issue-store resolution guard orders local request mutations with the
//! authoritative edge, even when the two ledgers are on different stores.

use std::sync::Arc;

use cairn_common::requests::{FencedCommandAct, RequestKind};
use cairn_db::storage::requests::{self as store, RunRequestResolution, RunRequestResolutionEdge};
use cairn_db::turso::params;
use cairn_uri::{parse_uri, CairnResource};

use crate::issues::{crud, relations};
use crate::orchestrator::Orchestrator;
use crate::storage::{LocalDb, RowExt};

pub(super) struct FilingIssue {
    pub(super) db: Arc<LocalDb>,
    pub(super) id: String,
    uri: String,
}

pub(super) fn raw_act(
    kind: RequestKind,
    target: Option<&str>,
) -> Result<Option<FencedCommandAct>, String> {
    if kind != RequestKind::FencedCommand {
        return Ok(None);
    }
    let act = super::fenced_command::decode_act(target)?;
    Ok(act.declaration.is_none().then_some(act))
}

/// The issue whose node filed a raw run request, from the issue's owning
/// store. `None` when no issue filed it, and when the issue was deleted: the
/// deletion is applied first (see [`settle_deleted`]), and what remains runs
/// unheld, as a request no issue filed.
pub(super) async fn filing_issue(
    orch: &Orchestrator,
    kind: RequestKind,
    target: Option<&str>,
) -> Result<Option<FilingIssue>, String> {
    let Some(act) = raw_act(kind, target)? else {
        return Ok(None);
    };
    let node = parse_uri(&act.node).ok_or("The frozen filing node address is invalid")?;
    let Some((project, number)) = node.project_key().zip(node.issue_number()) else {
        return Ok(None);
    };
    // The owning store is authoritative for its issues, so an absent row is a
    // deleted issue rather than one not yet replicated.
    let db = orch.db.for_project(project).await;
    let uri = CairnResource::Issue {
        project: project.into(),
        number,
    }
    .to_uri();
    let lookup = uri.clone();
    let found = db
        .read(move |conn| {
            let lookup = lookup.clone();
            Box::pin(async move { relations::resolve_issue_uri(conn, &lookup).await })
        })
        .await
        .map_err(|error| error.to_string())?;
    let Some(found) = found else {
        settle_deleted(orch, &uri).await?;
        return Ok(None);
    };
    Ok(Some(FilingIssue {
        db,
        id: found.issue_id,
        uri,
    }))
}

/// A deleted issue leaves no row to lock or journal edges on, and cannot be
/// reopened, so its deletion is applied as a final edge: every request its
/// nodes filed that no machine was sent settles as not run
/// (`filing_issue_deleted`), and one already sent runs on, as after a close.
async fn settle_deleted(orch: &Orchestrator, issue_uri: &str) -> Result<(), String> {
    let at = super::now();
    let deleted = RunRequestResolutionEdge {
        generation: 0,
        resolution: RunRequestResolution::Deleted,
        at,
    };
    let cancelled =
        store::reconcile_run_request_resolution(&orch.db.local, issue_uri, &[deleted], at)
            .await
            .map_err(|error| error.to_string())?;
    for attempt in cancelled {
        orch.fleet
            .cancel_request(&format!("fenced_command:{attempt}"));
    }
    super::delivery::kick();
    Ok(())
}

impl FilingIssue {
    pub(super) async fn lock(&self) -> crud::IssueResolutionGuard {
        crud::lock_resolution(&self.db, &self.id).await
    }

    pub(super) async fn reconcile_locked(
        &self,
        orch: &Orchestrator,
    ) -> Result<(i64, bool), String> {
        reconcile(orch, &self.db, &self.id, &self.uri).await
    }
}

/// Called with the owning issue's resolution guard.
pub(crate) async fn reconcile(
    orch: &Orchestrator,
    owning_db: &LocalDb,
    issue_id: &str,
    issue_uri: &str,
) -> Result<(i64, bool), String> {
    let id = issue_id.to_string();
    let (generation, terminal, history) = owning_db
        .read(move |conn| {
            let id = id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT resolution_generation, status IN ('merged','closed','done'),
                        run_request_resolution_edges FROM issues WHERE id=?1",
                        params![id],
                    )
                    .await?;
                let row = rows.next().await?.ok_or_else(|| {
                    crate::storage::DbError::Row("frozen filing issue disappeared".into())
                })?;
                Ok((row.i64(0)?, row.i64(1)? != 0, row.text(2)?))
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    let edges: Vec<RunRequestResolutionEdge> = serde_json::from_str(&history)
        .map_err(|error| format!("Invalid issue resolution history: {error}"))?;
    if terminal
        && edges
            .last()
            .is_none_or(|edge| edge.generation != generation)
    {
        return Err("The issue is resolved but its committed edge is not readable".into());
    }
    if !edges.is_empty() {
        let cancelled = store::reconcile_run_request_resolution(
            &orch.db.local,
            issue_uri,
            &edges,
            super::now(),
        )
        .await
        .map_err(|error| error.to_string())?;
        for attempt in cancelled {
            orch.fleet
                .cancel_request(&format!("fenced_command:{attempt}"));
        }
        super::delivery::kick();
    }
    Ok((generation, terminal))
}

/// What maintenance may do once [`reconcile_pending`] has run. A request that
/// cannot be reconciled holds back only what it could need: reclamation when
/// its commit may not yet be pinned, and its own filing issue's scratch.
#[derive(Debug, Default)]
pub(crate) struct PendingReconciliation {
    /// Why object reclamation waits: an acceptance recorded before held run
    /// inputs could not be reconciled, so its commit may have no pin. An
    /// acceptance with held inputs had its pin staged before it was recorded,
    /// and `run_commit_is_held` keeps that pin while it is unsettled.
    pub(crate) reclaim_deferred: Option<String>,
    /// Lowercased owner prefixes (`cairn://p/KEY/NUMBER/`, or the filing node
    /// itself) whose scratches stay open this pass.
    scratch_deferred: Vec<String>,
    /// A candidate whose filing node cannot be read holds every scratch.
    all_scratch_deferred: bool,
}

impl PendingReconciliation {
    pub(crate) fn defers_scratch_of(&self, owner_uri: &str) -> bool {
        let owner = format!("{}/", owner_uri.trim_end_matches('/').to_ascii_lowercase());
        self.all_scratch_deferred
            || self
                .scratch_deferred
                .iter()
                .any(|prefix| owner.starts_with(prefix.as_str()))
    }

    fn defer(&mut self, target: &str, legacy: bool, error: String) {
        match scratch_owner_prefix(target) {
            Some(prefix) => self.scratch_deferred.push(prefix),
            None => self.all_scratch_deferred = true,
        }
        if legacy && self.reclaim_deferred.is_none() {
            self.reclaim_deferred = Some(error);
        }
    }
}

/// The scratches a raw request's filing could reach: its issue's nodes, or the
/// filing node alone when no issue owns it.
fn scratch_owner_prefix(target: &str) -> Option<String> {
    let act = raw_act(RequestKind::FencedCommand, Some(target)).ok()??;
    let node = parse_uri(&act.node)?;
    let owner = match node.project_key().zip(node.issue_number()) {
        Some((project, number)) => CairnResource::Issue {
            project: project.into(),
            number,
        }
        .to_uri(),
        None => act.node.clone(),
    };
    Some(format!(
        "{}/",
        owner.trim_end_matches('/').to_ascii_lowercase()
    ))
}

/// Maintenance may only reclaim after it has observed the same committed
/// history a first grant would observe. No issue lock spans reclamation.
/// Every candidate is attempted; a failure is logged and narrows what the pass
/// may do rather than ending it.
pub(crate) async fn reconcile_pending(orch: &Orchestrator, project: &str) -> PendingReconciliation {
    let db = &orch.db.local;
    let mut pending = PendingReconciliation::default();
    let candidates = match db
        .query_all(
            "SELECT DISTINCT r.target,r.current_attempt FROM requests r
         LEFT JOIN request_attempts a ON a.id=r.current_attempt
         WHERE r.kind='fenced_command'
           AND (r.state IN ('open','accepted','acting')
                OR (a.settled=0 AND a.granted_at IS NOT NULL))
           AND r.target IS NOT NULL AND json_extract(r.target,'$.declaration') IS NULL
           AND json_extract(r.target,'$.project_id')=?1",
            params![project],
            |row| Ok((row.text(0)?, row.opt_text(1)?)),
        )
        .await
    {
        Ok(candidates) => candidates,
        Err(error) => {
            let error = format!("raw run requests are not readable: {error}");
            log::warn!("Run request reconciliation deferred for {project}: {error}");
            pending.all_scratch_deferred = true;
            pending.reclaim_deferred = Some(error);
            return pending;
        }
    };
    for (target, attempt_id) in candidates {
        let Err(error) = reconcile_candidate(orch, &target, attempt_id.as_deref()).await else {
            continue;
        };
        log::warn!("Run request reconciliation deferred for {project}: {error}");
        let legacy = match attempt_id.as_deref() {
            // Nothing was accepted, so no commit is owed a pin yet.
            None => false,
            Some(id) => !matches!(store::held_run_inputs(db, id).await, Ok(Some(_))),
        };
        pending.defer(&target, legacy, error);
    }
    pending
}

async fn reconcile_candidate(
    orch: &Orchestrator,
    target: &str,
    attempt_id: Option<&str>,
) -> Result<(), String> {
    use cairn_common::requests::{HeldRunInputFailure, RequestAttemptOutcome, RequestState};
    use serde_json::json;

    let db = &orch.db.local;
    let Some(issue) = filing_issue(orch, RequestKind::FencedCommand, Some(target)).await? else {
        return Ok(());
    };
    let _guard = issue.lock().await;
    issue.reconcile_locked(orch).await?;
    let Some(id) = attempt_id else {
        return Ok(());
    };
    let Some(attempt) = store::get_attempt(db, id)
        .await
        .map_err(|error| error.to_string())?
    else {
        return Ok(());
    };
    if store::attempt_granted(db, id)
        .await
        .map_err(|error| error.to_string())?
    {
        if store::held_run_inputs(db, id)
            .await
            .map_err(|error| error.to_string())?
            .is_none()
        {
            // The commit is known even when a legacy grant doesn't
            // identify its scratch. Protect the object, not a new run.
            let accepted = attempt
                .acceptance
                .fenced_command
                .as_ref()
                .ok_or("Legacy grant lacks its frozen act")?;
            if !store::run_commit_is_held(
                db,
                &attempt.acceptance.request_ids[0],
                id,
                &accepted.act.commit,
            )
            .await
            .map_err(|error| error.to_string())?
            {
                return Ok(());
            }
            let repo = crate::mcp::handlers::branch::project_repository_path(
                orch,
                &accepted.act.project_id,
            )
            .await?;
            let _pin = super::fenced_command::commit_pin::stage(
                &repo,
                &attempt.acceptance.request_ids[0],
                id,
                &accepted.act.commit,
            )
            .await?;
        }
        return Ok(());
    }
    if !matches!(attempt.state, RequestState::Accepted | RequestState::Acting) {
        return Ok(());
    }
    if let Err((failure, detail)) =
        super::fenced_command::recover_legacy_inputs(orch, &attempt.acceptance).await
    {
        if failure == HeldRunInputFailure::TemporarySyncFailure {
            return Err(detail);
        }
        let report = super::scrub_document(json!({
            "evidence":{"ran":false, "output":"", "notRunReason":failure,
                        "cellAttemptId":id, "detail":detail}
        }));
        let receipt = format!("legacy-inputs:{id}");
        if let Some(claim) = attempt.claim_id.as_deref() {
            store::report_request(
                db,
                id,
                claim,
                &receipt,
                RequestAttemptOutcome::Failed,
                report,
                true,
                super::now(),
            )
            .await
            .map_err(|error| error.to_string())?;
        } else {
            store::fail_unclaimed_request(
                db,
                &attempt.authorization_event_id,
                &attempt.acceptance,
                &receipt,
                report,
                super::now(),
            )
            .await
            .map_err(|error| error.to_string())?;
        }
        orch.fleet.cancel_request(&format!("fenced_command:{id}"));
        super::delivery::kick();
    }
    Ok(())
}

pub(super) async fn reconcile_target(
    orch: &Orchestrator,
    kind: RequestKind,
    target: Option<&str>,
) -> Result<Option<crud::IssueResolutionGuard>, String> {
    let Some(issue) = filing_issue(orch, kind, target).await? else {
        return Ok(None);
    };
    let guard = issue.lock().await;
    issue.reconcile_locked(orch).await?;
    Ok(Some(guard))
}

pub(crate) async fn clear_unsent_mark(
    orch: &Orchestrator,
    attempt_id: &str,
    claim: &str,
    at: i64,
) -> Result<(), String> {
    let attempt = store::get_attempt(&orch.db.local, attempt_id)
        .await
        .map_err(|error| error.to_string())?
        .ok_or("The attempt no longer exists")?;
    let issue = filing_issue(
        orch,
        attempt.acceptance.kind,
        attempt.acceptance.target.as_deref(),
    )
    .await?;
    let _guard = if let Some(issue) = &issue {
        Some(issue.lock().await)
    } else {
        None
    };
    store::clear_attempt_granted(&orch.db.local, attempt_id, claim, at)
        .await
        .map_err(|error| error.to_string())?;
    if let Some(issue) = &issue {
        issue.reconcile_locked(orch).await?;
    }
    Ok(())
}

pub(crate) async fn mark_granted(
    orch: &Orchestrator,
    attempt_id: &str,
    claim: &str,
    at: i64,
) -> Result<(), String> {
    let attempt = store::get_attempt(&orch.db.local, attempt_id)
        .await
        .map_err(|error| error.to_string())?
        .ok_or("The attempt no longer exists")?;
    let issue = filing_issue(
        orch,
        attempt.acceptance.kind,
        attempt.acceptance.target.as_deref(),
    )
    .await?;
    let _guard = if let Some(issue) = issue.as_ref() {
        let guard = issue.lock().await;
        issue.reconcile_locked(orch).await?;
        Some(guard)
    } else {
        None
    };
    let local_issue = issue
        .as_ref()
        .filter(|issue| Arc::ptr_eq(&issue.db, &orch.db.local))
        .map(|issue| issue.id.as_str());
    store::mark_attempt_granted_for_issue(&orch.db.local, attempt_id, claim, at, local_issue)
        .await
        .map_err(|error| error.to_string())
}
