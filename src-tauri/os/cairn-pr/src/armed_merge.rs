use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, LazyLock, Mutex};

use cairn_core::execution::checks_status::{armed_merge_checks_at_head, current_base_conflict};
use cairn_core::execution::review_verdicts::{
    carry_in_flight, head_move, review_readiness, HeadMove, ReviewReadiness,
};
use cairn_core::internal::orchestrator::{shared_keyed_lock, Orchestrator};
use cairn_core::models::PendingMergeState;
use cairn_core_base::batch_merge_members as members;
use cairn_core_base::merge_intents::{self, MergeIntent, MergeIntentState, NewMergeIntent};
use cairn_core_base::merge_requests::resolution::{MergePrecondition, PrResolutionAttribution};
use cairn_core_base::storage::{LocalDb, RowExt};

use crate::actions::{merge_pr_for_job_preserving_run, MrContext};
use crate::batch_members;

type IntentLocks = Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>;
static INTENT_LOCKS: LazyLock<IntentLocks> = LazyLock::new(Default::default);

pub(crate) fn intent_lock(mr_id: &str) -> Arc<tokio::sync::Mutex<()>> {
    shared_keyed_lock(&INTENT_LOCKS, mr_id.to_owned())
}

#[derive(Debug, serde::Serialize)]
pub struct ArmedMergeStatus {
    pub state: PendingMergeState,
    pub head_sha: String,
    pub waiting_on: Vec<String>,
    pub bounce_count: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub batch_issue: Option<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub seat_kept_by: Vec<String>,
}

impl ArmedMergeStatus {
    pub(crate) fn armed(head: &str, waiting_on: Vec<String>) -> Self {
        Self {
            state: PendingMergeState::Armed,
            head_sha: head.to_owned(),
            waiting_on,
            bounce_count: 0,
            batch_issue: None,
            seat_kept_by: Vec::new(),
        }
    }
}

impl fmt::Display for ArmedMergeStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let head = &self.head_sha;
        match self.state {
            PendingMergeState::Armed | PendingMergeState::Landing => {
                write!(f, "Merge armed for `{head}`")?;
            }
            PendingMergeState::Batched => write!(f, "Batched at `{head}`")?,
            PendingMergeState::Sealed => {
                write!(f, "Sealed at `{head}`")?;
                if let Some(batch) = &self.batch_issue {
                    write!(f, " into {batch}")?;
                }
            }
            PendingMergeState::Rebasing => write!(
                f,
                "Rebasing from `{head}` (conflict repair {} of {})",
                self.bounce_count,
                members::MAX_BOUNCES
            )?,
        }
        if !self.waiting_on.is_empty() {
            write!(f, "; waiting on {}", self.waiting_on.join(", "))?;
        }
        if !self.seat_kept_by.is_empty() {
            write!(
                f,
                "; its run-queue seat is kept by {}",
                self.seat_kept_by.join(", ")
            )?;
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
pub(crate) enum ForgeLag {
    Disarms,
    WaitsIfCarried,
    Waits,
}

pub(crate) enum Readiness {
    Ready,
    Waiting(Vec<String>),
    Disarm(String),
}

async fn pr_state(db: &LocalDb, mr_id: &str) -> Result<Option<(String, Option<String>)>, String> {
    db.query_opt(
        "SELECT status, head_sha FROM merge_requests WHERE id = ?1",
        (mr_id.to_owned(),),
        |row| Ok((row.text(0)?, row.opt_text(1)?)),
    )
    .await
    .map_err(|error| error.to_string())
}

pub(crate) async fn readiness(
    orch: &Orchestrator,
    db: &LocalDb,
    intent: &MergeIntent,
) -> Result<Readiness, String> {
    let request = &intent.request;
    let Some((status, recorded_head)) = pr_state(db, &request.merge_request_id).await? else {
        return Ok(Readiness::Disarm(
            "the pull request no longer exists".into(),
        ));
    };
    if status != "open" {
        return Ok(Readiness::Disarm(format!("the pull request is {status}")));
    }
    if recorded_head.as_deref() != Some(request.head_sha.as_str()) {
        return Ok(Readiness::Disarm(
            "the submitted pull request head changed".into(),
        ));
    }
    let head = cairn_core::execution::cache::resolve_job_logical_head(orch, &intent.job_id)
        .await
        .map_err(|error| error.to_string())?;
    if head != request.head_sha {
        return Ok(Readiness::Disarm(format!(
            "the branch advanced to `{head}`"
        )));
    }
    head_readiness(orch, db, &intent.job_id, &head).await
}

pub(crate) async fn head_readiness(
    orch: &Orchestrator,
    db: &LocalDb,
    job_id: &str,
    head: &str,
) -> Result<Readiness, String> {
    let job = cairn_core_base::jobs::queries::get_job(db, job_id)
        .await
        .map_err(|error| error.to_string())?;
    let mut waiting = Vec::new();
    if let (Some(execution), Some(branch)) = (&job.execution_id, &job.branch) {
        match review_readiness(db, execution, &job.project_id, branch, head).await? {
            ReviewReadiness::Approved(_) | ReviewReadiness::Disabled => {}
            ReviewReadiness::Active | ReviewReadiness::Pending => {
                waiting.push("canonical review approval".to_owned());
            }
            ReviewReadiness::TerminalNonapproval(reason) => return Ok(Readiness::Disarm(reason)),
        }
    } else if job.execution_id.is_some() {
        return Err("The producer has an execution but no review branch".into());
    }
    if let Some(conflict) = current_base_conflict(orch, job_id).await {
        return Ok(Readiness::Disarm(conflict));
    }
    let checks = armed_merge_checks_at_head(orch, job_id, head).await?;
    if !checks.failed.is_empty() {
        return Ok(Readiness::Disarm(format!(
            "checks failed: {}",
            checks.failed.join(", ")
        )));
    }
    waiting.extend(
        checks
            .unverified
            .into_iter()
            .map(|name| format!("check `{name}`")),
    );
    if waiting.is_empty() {
        Ok(Readiness::Ready)
    } else {
        Ok(Readiness::Waiting(waiting))
    }
}

pub(crate) async fn require_ready(
    orch: &Orchestrator,
    db: &LocalDb,
    mr_id: &str,
) -> Result<(), String> {
    let intent = merge_intents::get(db, mr_id)
        .await?
        .filter(|intent| intent.state == MergeIntentState::Landing)
        .ok_or_else(|| "No claimed merge intent for this pull request".to_owned())?;
    match readiness(orch, db, &intent).await {
        Ok(Readiness::Ready) => Ok(()),
        Ok(Readiness::Waiting(waiting)) => {
            Err(format!("The armed head now awaits {}", waiting.join(", ")))
        }
        Ok(Readiness::Disarm(reason)) => Err(reason),
        Err(unread) => {
            release_unjudged(db, mr_id).await;
            Err(unread)
        }
    }
}

pub(crate) async fn release_unjudged(db: &LocalDb, mr_id: &str) {
    if let Err(error) = merge_intents::release(db, mr_id).await {
        log::warn!("Armed merge {mr_id}: the landing claim could not be released: {error}");
    }
}

pub async fn read_status(
    orch: &Orchestrator,
    db: &LocalDb,
    mr_id: &str,
) -> Result<Option<ArmedMergeStatus>, String> {
    if let Some(member) = members::active(db, mr_id).await? {
        return batch_members::status(orch, db, &member).await.map(Some);
    }
    let Some(intent) = merge_intents::get(db, mr_id).await? else {
        return Ok(None);
    };
    let (state, waiting_on) = match intent.state {
        MergeIntentState::Settled => return Ok(None),
        MergeIntentState::Landing => (
            PendingMergeState::Landing,
            vec!["the landing result".into()],
        ),
        MergeIntentState::Armed => (
            PendingMergeState::Armed,
            match armed_readiness(orch, db, &intent).await {
                Ok(Readiness::Waiting(waiting)) => waiting,
                Ok(Readiness::Ready) => match batch_members::enrols(orch, db, &intent).await {
                    Ok(true) => vec![batch_members::TURN_END.into()],
                    Ok(false) => vec!["landing".into()],
                    Err(reason) => vec![format!("readiness evidence: {reason}")],
                },
                Ok(Readiness::Disarm(reason)) => vec![format!("disarm: {reason}")],
                Err(reason) => vec![format!("readiness evidence: {reason}")],
            },
        ),
    };
    Ok(Some(ArmedMergeStatus {
        state,
        ..ArmedMergeStatus::armed(&intent.request.head_sha, waiting_on)
    }))
}

// WHY: a base carry moves a batch's branch before the pull request row and the patch comparison are
// recorded, and its armer has no turn to arm it again.
async fn batch_carry(
    orch: &Orchestrator,
    db: &LocalDb,
    intent: &MergeIntent,
) -> Result<Option<(String, HeadMove)>, String> {
    let Some(pull) = batch_members::pull(db, &intent.request.merge_request_id).await? else {
        return Ok(None);
    };
    if pull.status != "open" || !batch_members::is_batch(db, &pull).await? {
        return Ok(None);
    }
    let pinned = &intent.request.head_sha;
    let live = cairn_core::execution::cache::resolve_job_logical_head(orch, &intent.job_id)
        .await
        .map_err(|error| error.to_string())?;
    if live != pull.head
        && carry_in_flight(db, &pull.project_id, &pull.branch, &pull.head, &live).await?
    {
        return Ok(Some((live, HeadMove::Unproven)));
    }
    if pull.head == *pinned {
        return Ok(None);
    }
    let moved = head_move(db, &pull.project_id, &pull.branch, pinned, &pull.head).await?;
    Ok(Some((pull.head, moved)))
}

async fn armed_readiness(
    orch: &Orchestrator,
    db: &LocalDb,
    intent: &MergeIntent,
) -> Result<Readiness, String> {
    match batch_carry(orch, db, intent).await? {
        Some((_, HeadMove::Identical | HeadMove::Unproven)) => Ok(Readiness::Waiting(vec![
            "the base carry to be recorded".into(),
        ])),
        _ => readiness(orch, db, intent).await,
    }
}

pub(crate) async fn announce(orch: &Orchestrator, db: &LocalDb, job_id: &str) {
    orch.pr_refresh_cache()
        .invalidate(job_id, "pending-merge-changed");
    match cairn_core_base::merge_requests::context::try_resolve_mr_context_for_job(db, job_id).await
    {
        Ok(Some(context)) => {
            crate::actions::refresh::emit_merge_request_change(orch, &context, "update", None);
        }
        Ok(None) => {}
        Err(error) => log::warn!("Pending merge change of {job_id} was not announced: {error}"),
    }
}

pub struct ArmMerge<'a> {
    pub method: Option<String>,
    pub precondition: Option<MergePrecondition>,
    pub attribution: PrResolutionAttribution,
    pub subscriber_job_id: Option<String>,
    pub response_run_id: Option<&'a str>,
}

pub async fn arm(
    orch: &Orchestrator,
    db: &LocalDb,
    context: &MrContext,
    options: ArmMerge<'_>,
) -> Result<String, String> {
    cairn_core::execution::pacing::refuse_paced_actor(orch, options.response_run_id).await?;
    crate::actions::refuse_deferred_merge_policy(orch, &context.job_id, Some(&options.attribution))
        .await?;
    let method = options.method.unwrap_or_else(|| "squash".into());
    let (_, head) = pr_state(db, &context.mr_id)
        .await?
        .ok_or_else(|| "The pull request no longer exists".to_owned())?;
    let head = head
        .filter(|head| !head.is_empty())
        .ok_or_else(|| "The pull request has no submitted head".to_owned())?;
    let lock = intent_lock(&context.mr_id);
    let _guard = lock.lock().await;
    if let Some(member) = members::active(db, &context.mr_id).await? {
        return Err(format!(
            "This pull request is already armed: {}",
            batch_members::status(orch, db, &member).await?
        ));
    }
    let request = NewMergeIntent {
        id: uuid::Uuid::now_v7().to_string(),
        merge_request_id: context.mr_id.clone(),
        head_sha: head.clone(),
        actor_kind: options.attribution.actor_kind.into(),
        actor_identity: options.attribution.actor_identity,
        surface: options.attribution.surface.into(),
        notification_destination: options.subscriber_job_id.unwrap_or_default(),
        method,
        precondition: options.precondition.map(|value| match value {
            MergePrecondition::PinBump => "pinBump".into(),
        }),
    };
    if !merge_intents::arm(db, &request).await? {
        return Err("Cannot arm this merge: an intent is outstanding, or the pull request or its submitted head changed".into());
    }
    orch.invalidate_node_check_status(&context.job_id, "merge armed");
    let reconciled = reconcile_locked(orch, db, &context.mr_id, options.response_run_id).await;
    announce(orch, db, &context.job_id).await;
    match reconciled {
        Ok(Some(summary)) => Ok(summary),
        Ok(None) => Ok(format!("Merge armed for `{head}`.")),
        Err(error) => Ok(format!(
            "Merge armed for `{head}`; reconciliation will recheck readiness: {error}"
        )),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub enum CancelOutcome {
    Cancelled,
    LeftOnBatchBranch,
    NothingToCancel,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MergeCancellation {
    pub outcome: CancelOutcome,
    pub reply: String,
}

impl MergeCancellation {
    pub(crate) fn nothing(reply: &str) -> Self {
        Self {
            outcome: CancelOutcome::NothingToCancel,
            reply: reply.into(),
        }
    }
}

pub async fn cancel(
    orch: &Orchestrator,
    db: &LocalDb,
    mr_id: &str,
    reason: Option<&str>,
) -> Result<MergeCancellation, String> {
    const NOT_CANCELLABLE: &str = "No cancellable merge is armed for this pull request.";
    let lock = intent_lock(mr_id);
    let _guard = lock.lock().await;
    if let Some(member) = members::active(db, mr_id).await? {
        return batch_members::cancel(orch, db, &member, reason).await;
    }
    let Some(intent) = merge_intents::get(db, mr_id).await? else {
        return Ok(MergeCancellation::nothing(
            "No merge is armed for this pull request.",
        ));
    };
    if intent.state != MergeIntentState::Armed {
        return Ok(MergeCancellation::nothing(NOT_CANCELLABLE));
    }
    let reply = finish(
        orch,
        db,
        &intent,
        match reason {
            Some(reason) => format!(
                "Merge for `{}{CANCELLED}: {reason}",
                intent.request.head_sha
            ),
            None => format!("Merge for `{}{CANCELLED}.", intent.request.head_sha),
        },
    )
    .await?;
    // WHY: a pull request resolved outside this lock settles its intent first, and `finish` still
    // returns the outcome it was asked to record.
    let recorded = merge_intents::get(db, mr_id)
        .await?
        .and_then(|intent| intent.outcome);
    if recorded.as_deref() != Some(reply.as_str()) {
        return Ok(MergeCancellation::nothing(NOT_CANCELLABLE));
    }
    Ok(MergeCancellation {
        outcome: CancelOutcome::Cancelled,
        reply,
    })
}

const CANCELLED: &str = "` cancelled";

pub(crate) fn was_cancelled(outcome: &str) -> bool {
    outcome.contains(CANCELLED)
}

pub(crate) async fn notify_armer(
    orch: &Orchestrator,
    request: &NewMergeIntent,
    outcome: &str,
) -> Result<(), String> {
    if request.notification_destination.is_empty() {
        orch.notifier.emit_change("operator_notifications");
    } else {
        cairn_core::internal::orchestrator::parent_wake::deliver_system_notice(
            orch,
            &request.notification_destination,
            &format!("armed-merge:{}", request.id),
            &format!("Armed PR merge: {outcome}"),
        )
        .await?;
    }
    Ok(())
}

async fn notify(
    orch: &Orchestrator,
    db: &LocalDb,
    intent: &MergeIntent,
    outcome: &str,
) -> Result<(), String> {
    let request = &intent.request;
    notify_armer(orch, request, outcome).await?;
    merge_intents::mark_notified(db, &request.merge_request_id, &request.id).await?;
    Ok(())
}

async fn finish(
    orch: &Orchestrator,
    db: &LocalDb,
    intent: &MergeIntent,
    outcome: String,
) -> Result<String, String> {
    if merge_intents::settle(
        db,
        &intent.request.merge_request_id,
        &intent.request.id,
        intent.state,
        &outcome,
    )
    .await?
    {
        if let Err(error) = notify(orch, db, intent, &outcome).await {
            log::warn!("Armed merge notification {}: {error}", intent.request.id);
        }
        announce(orch, db, &intent.job_id).await;
        crate::batch_coordinator::kick(orch, &intent.job_id);
    }
    Ok(outcome)
}

async fn observed_pr_change(
    orch: &Orchestrator,
    db: &LocalDb,
    intent: &MergeIntent,
    lag: ForgeLag,
) -> Result<Option<Readiness>, String> {
    use cairn_core::models::{MergeableState, PrState};

    let remote = db.query_opt(
        "SELECT github_pr_number IS NOT NULL AND NOT is_local FROM merge_requests WHERE id = ?1",
        (intent.request.merge_request_id.clone(),),
        |row| Ok(row.i64(0)? != 0),
    ).await.map_err(|error| error.to_string())?;
    if remote != Some(true) {
        return Ok(None);
    }
    let snapshot = crate::actions::refresh::pr_snapshot_for_job(orch, &intent.job_id, None).await?;
    match snapshot.cache.state {
        PrState::Merged | PrState::Closed => {
            return Ok(Some(Readiness::Disarm(format!(
                "the forge reports the pull request is {}",
                snapshot.cache.state
            ))))
        }
        PrState::Unpublished => return Err("The published PR state could not be confirmed".into()),
        PrState::Open => {}
    }
    let forge_head = snapshot
        .github_head
        .as_deref()
        .filter(|head| !head.is_empty())
        .ok_or_else(|| "The forge has not confirmed the published head".to_owned())?;
    let head = &intent.request.head_sha;
    if forge_head != head {
        let waits = match lag {
            ForgeLag::Disarms => false,
            ForgeLag::Waits => true,
            ForgeLag::WaitsIfCarried => {
                match batch_members::pull(db, &intent.request.merge_request_id).await? {
                    Some(pull) => {
                        head_move(db, &pull.project_id, &pull.branch, forge_head, head).await?
                            == HeadMove::Identical
                    }
                    None => false,
                }
            }
        };
        return Ok(Some(if waits {
            Readiness::Waiting(vec![format!("publication of `{head}`")])
        } else {
            Readiness::Disarm(format!("the forge head changed to `{forge_head}`"))
        }));
    }
    Ok((snapshot.cache.mergeable == MergeableState::Conflicting)
        .then(|| Readiness::Disarm("the pull request conflicts with its base".into())))
}

pub(crate) async fn live_readiness(
    orch: &Orchestrator,
    db: &LocalDb,
    intent: &MergeIntent,
    lag: ForgeLag,
) -> Result<Readiness, String> {
    let local = readiness(orch, db, intent).await?;
    if matches!(local, Readiness::Disarm(_)) {
        return Ok(local);
    }
    Ok(observed_pr_change(orch, db, intent, lag)
        .await?
        .unwrap_or(local))
}

async fn judge_armed(
    orch: &Orchestrator,
    db: &LocalDb,
    intent: &mut MergeIntent,
) -> Result<Readiness, String> {
    let lag = match batch_carry(orch, db, intent).await? {
        Some((_, HeadMove::Unproven)) => {
            return Ok(Readiness::Waiting(vec![
                "the base carry to be recorded".into()
            ]));
        }
        Some((head, HeadMove::Identical)) => {
            if !merge_intents::repin(db, &intent.request, &head).await? {
                return Err("The armed merge changed while it followed a base carry".into());
            }
            intent.request.head_sha = head;
            ForgeLag::WaitsIfCarried
        }
        Some((_, HeadMove::Regenerated | HeadMove::Changed)) => ForgeLag::Disarms,
        None => match batch_members::pull(db, &intent.request.merge_request_id).await? {
            Some(pull) if batch_members::is_batch(db, &pull).await? => ForgeLag::WaitsIfCarried,
            _ => ForgeLag::Disarms,
        },
    };
    live_readiness(orch, db, intent, lag).await
}

fn armed_by(request: &NewMergeIntent) -> Result<PrResolutionAttribution, String> {
    match (
        request.actor_kind.as_str(),
        request.actor_identity.as_deref(),
        request.surface.as_str(),
    ) {
        ("agent", Some(home), "agent-resource-write") => {
            Ok(PrResolutionAttribution::agent(home.to_owned()))
        }
        ("operator-ui", None, "operator-ui") => Ok(PrResolutionAttribution::operator_ui()),
        ("internal", Some(batch), crate::batch_coordinator::SURFACE) => Ok(
            PrResolutionAttribution::internal(crate::batch_coordinator::SURFACE, batch),
        ),
        _ => Err("The armed merge has unrecognized attribution".into()),
    }
}

pub(crate) async fn policy_refusal(
    orch: &Orchestrator,
    job_id: &str,
    request: &NewMergeIntent,
) -> Result<Option<String>, String> {
    crate::actions::deferred_merge_refusal(orch, job_id, Some(&armed_by(request)?)).await
}

async fn reconcile_locked(
    orch: &Orchestrator,
    db: &LocalDb,
    mr_id: &str,
    response_run_id: Option<&str>,
) -> Result<Option<String>, String> {
    if let Some(standing) = Box::pin(batch_members::reconcile(orch, db, mr_id)).await? {
        return Ok(Some(standing));
    }
    let Some(mut intent) = merge_intents::get(db, mr_id).await? else {
        return Ok(None);
    };
    let judged = match intent.state {
        MergeIntentState::Armed => Some(match judge_armed(orch, db, &mut intent).await? {
            Readiness::Disarm(reason) => Readiness::Disarm(reason),
            judged => {
                match Box::pin(policy_refusal(orch, &intent.job_id, &intent.request)).await? {
                    Some(refusal) => Readiness::Disarm(refusal.trim_end_matches('.').to_owned()),
                    None => judged,
                }
            }
        }),
        MergeIntentState::Landing | MergeIntentState::Settled => None,
    };
    let request = &intent.request;
    let outcome = match intent.state {
        MergeIntentState::Settled => {
            if let Some(outcome) = intent.outcome.as_deref().filter(|_| !intent.notified) {
                notify(orch, db, &intent, outcome).await?;
            }
            return Ok(intent.outcome);
        }
        MergeIntentState::Landing => {
            let state = pr_state(db, mr_id).await?;
            if state.is_some_and(|(status, _)| status == "merged") {
                format!(
                    "The pull request for `{}` was recorded as merged.",
                    request.head_sha
                )
            } else {
                format!("Merge for `{}` disarmed: the landing was interrupted; inspect the PR before trying again.", request.head_sha)
            }
        }
        MergeIntentState::Armed => match judged {
            None => return Ok(None),
            Some(Readiness::Waiting(waiting_on)) => {
                let suites = cairn_core::execution::checks::handoff::answer_armed_suites(
                    orch,
                    &intent.job_id,
                    &request.head_sha,
                )
                .await
                .unwrap_or_else(|error| {
                    log::warn!(
                        "Armed merge {mr_id}: the suites it waits on are filed at the next pass: {error}"
                    );
                    Default::default()
                });
                if !suites.filed.is_empty() {
                    log::info!(
                        "Armed merge {mr_id}: filed suites it waits on: {}",
                        suites.filed.join(", ")
                    );
                }
                if suites.stranded.is_empty() {
                    return Ok(Some(
                        ArmedMergeStatus::armed(&request.head_sha, waiting_on).to_string(),
                    ));
                }
                format!(
                    "Merge for `{}` disarmed: nothing will run these checks again: {}. Request them, \
                     then arm the merge again.",
                    request.head_sha,
                    suites.stranded.join(", ")
                )
            }
            Some(Readiness::Disarm(reason)) => {
                format!("Merge for `{}` disarmed: {reason}.", request.head_sha)
            }
            Some(Readiness::Ready) if batch_members::enrols(orch, db, &intent).await? => {
                return Box::pin(batch_members::enroll(orch, db, &intent))
                    .await
                    .map(|status| Some(status.to_string()));
            }
            Some(Readiness::Ready) => {
                let attribution = armed_by(request)?;
                let precondition = request
                    .precondition
                    .as_deref()
                    .map(str::parse)
                    .transpose()?;
                if !merge_intents::claim(db, mr_id, &request.id).await? {
                    return Ok(None);
                }
                intent.state = MergeIntentState::Landing;
                match merge_pr_for_job_preserving_run(
                    orch,
                    &intent.job_id,
                    Some(request.method.clone()),
                    Some(attribution),
                    precondition,
                    response_run_id,
                    Some((mr_id, &request.head_sha)),
                )
                .await
                {
                    Ok(reply) => reply,
                    Err(error) => {
                        let released = merge_intents::get(db, mr_id)
                            .await?
                            .is_some_and(|current| current.state == MergeIntentState::Armed);
                        if released {
                            return Err(error);
                        }
                        format!("Merge for `{}` disarmed: {error}", request.head_sha)
                    }
                }
            }
        },
    };
    finish(orch, db, &intent, outcome).await.map(Some)
}

async fn reconcile_one(orch: &Orchestrator, db: &LocalDb, mr_id: &str) {
    let lock = intent_lock(mr_id);
    let _guard = lock.lock().await;
    if let Err(error) = reconcile_locked(orch, db, mr_id, None).await {
        log::warn!("Armed merge {mr_id}: {error}");
    }
}

pub(crate) async fn reconcile_all(orch: &Orchestrator) {
    for db in orch.db.all_dbs().await {
        let mut after = None;
        loop {
            let intents = match merge_intents::pending(&db, after.as_deref(), 64).await {
                Ok(intents) => intents,
                Err(error) => {
                    log::warn!("Armed merge recovery: {error}");
                    break;
                }
            };
            if intents.is_empty() {
                break;
            }
            for intent in intents {
                reconcile_one(orch, &db, &intent.request.merge_request_id).await;
                after = Some(intent.request.merge_request_id);
            }
        }
        let mut after = None;
        loop {
            let page = match members::pending(&db, after.as_deref(), 64).await {
                Ok(page) => page,
                Err(error) => {
                    log::warn!("Batch membership recovery: {error}");
                    break;
                }
            };
            if page.is_empty() {
                break;
            }
            for member in page {
                reconcile_one(orch, &db, &member.request.merge_request_id).await;
                after = Some(member.request.id);
            }
        }
    }
}

pub(crate) fn signal(orch: &Orchestrator, job_id: &str) {
    let worker = orch.clone();
    let job_id = job_id.to_owned();
    let failed_job_id = job_id.clone();
    orch.spawn_detached_or(
        async move {
            if let Err(error) = reconcile_affected(&worker, &job_id).await {
                log::warn!("Armed merge settlement for {job_id}: {error}");
            }
        },
        move || log::warn!("Could not start armed merge settlement for {failed_job_id}"),
    );
}

#[doc(hidden)]
pub fn reconcile_affected<'a>(
    orch: &'a Orchestrator,
    job_id: &'a str,
) -> futures_util::future::BoxFuture<'a, Result<(), String>> {
    Box::pin(async move {
        let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
            .await
            .map_err(|error| error.to_string())?;
        let ids = db
            .query_all(
                "SELECT i.merge_request_id
                 FROM merge_intents i JOIN merge_requests m ON m.id = i.merge_request_id
                 JOIN jobs producer ON producer.id = m.job_id JOIN jobs changed ON changed.id = ?1
                 WHERE i.notified = 0 AND (producer.id = changed.id
                    OR producer.execution_id = changed.execution_id)
                 UNION
                 SELECT b.merge_request_id
                 FROM batch_merge_members b JOIN jobs changed ON changed.id = ?1
                 WHERE b.notified = 0 AND (b.job_id = changed.id
                    OR b.execution_id = changed.execution_id)",
                (job_id.to_owned(),),
                |row| row.text(0),
            )
            .await
            .map_err(|error| error.to_string())?;
        for id in ids {
            reconcile_one(orch, &db, &id).await;
        }
        Ok(())
    })
}
