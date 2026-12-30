use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, LazyLock, Mutex};

use cairn_core::execution::checks_status::{armed_merge_checks_at_head, current_base_conflict};
use cairn_core::execution::review_verdicts::{review_readiness, ReviewReadiness};
use cairn_core::internal::orchestrator::{shared_keyed_lock, Orchestrator};
use cairn_core_base::merge_intents::{self, MergeIntent, MergeIntentState, NewMergeIntent};
use cairn_core_base::merge_requests::resolution::{MergePrecondition, PrResolutionAttribution};
use cairn_core_base::storage::{LocalDb, RowExt};

use crate::actions::{merge_pr_for_job_preserving_run, MrContext};

type IntentLocks = Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>;
static INTENT_LOCKS: LazyLock<IntentLocks> = LazyLock::new(Default::default);

#[derive(Debug, serde::Serialize)]
pub struct ArmedMergeStatus {
    pub head_sha: String,
    pub waiting_on: Vec<String>,
}

impl fmt::Display for ArmedMergeStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Merge armed for `{}`", self.head_sha)?;
        if !self.waiting_on.is_empty() {
            write!(f, "; waiting on {}", self.waiting_on.join(", "))?;
        }
        Ok(())
    }
}

enum Readiness {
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

async fn readiness(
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
    let job = cairn_core_base::jobs::queries::get_job(db, &intent.job_id)
        .await
        .map_err(|error| error.to_string())?;
    let mut waiting = Vec::new();
    if let (Some(execution), Some(branch)) = (&job.execution_id, &job.branch) {
        match review_readiness(db, execution, &job.project_id, branch, &head).await? {
            ReviewReadiness::Approved(_) | ReviewReadiness::Disabled => {}
            ReviewReadiness::Active | ReviewReadiness::Pending => {
                waiting.push("canonical review approval".to_owned());
            }
            ReviewReadiness::TerminalNonapproval(reason) => return Ok(Readiness::Disarm(reason)),
        }
    } else if job.execution_id.is_some() {
        return Err("The producer has an execution but no review branch".into());
    }
    if let Some(conflict) = current_base_conflict(orch, &intent.job_id).await {
        return Ok(Readiness::Disarm(conflict));
    }
    let checks = armed_merge_checks_at_head(orch, &intent.job_id, &head).await?;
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
    let Some(intent) = merge_intents::get(db, mr_id).await? else {
        return Ok(None);
    };
    let waiting_on = match intent.state {
        MergeIntentState::Settled => return Ok(None),
        MergeIntentState::Landing => vec!["the landing result".into()],
        MergeIntentState::Armed => match readiness(orch, db, &intent).await {
            Ok(Readiness::Waiting(waiting)) => waiting,
            Ok(Readiness::Ready) => vec!["landing".into()],
            Ok(Readiness::Disarm(reason)) => vec![format!("disarm: {reason}")],
            Err(reason) => vec![format!("readiness evidence: {reason}")],
        },
    };
    Ok(Some(ArmedMergeStatus {
        head_sha: intent.request.head_sha,
        waiting_on,
    }))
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
    crate::actions::refuse_deferred_merge_policy(orch, &context.job_id).await?;
    let method = options.method.unwrap_or_else(|| "squash".into());
    let (_, head) = pr_state(db, &context.mr_id)
        .await?
        .ok_or_else(|| "The pull request no longer exists".to_owned())?;
    let head = head
        .filter(|head| !head.is_empty())
        .ok_or_else(|| "The pull request has no submitted head".to_owned())?;
    let lock = shared_keyed_lock(&INTENT_LOCKS, context.mr_id.clone());
    let _guard = lock.lock().await;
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
    match reconcile_locked(orch, db, &context.mr_id, options.response_run_id).await {
        Ok(Some(summary)) => Ok(summary),
        Ok(None) => Ok(format!("Merge armed for `{head}`.")),
        Err(error) => Ok(format!(
            "Merge armed for `{head}`; reconciliation will recheck readiness: {error}"
        )),
    }
}

pub async fn cancel(orch: &Orchestrator, db: &LocalDb, mr_id: &str) -> Result<String, String> {
    let lock = shared_keyed_lock(&INTENT_LOCKS, mr_id.to_owned());
    let _guard = lock.lock().await;
    let Some(intent) = merge_intents::get(db, mr_id).await? else {
        return Ok("No merge is armed for this pull request.".into());
    };
    if intent.state != MergeIntentState::Armed {
        return Ok("No cancellable merge is armed for this pull request.".into());
    }
    finish(
        orch,
        db,
        &intent,
        format!("Merge for `{}` cancelled.", intent.request.head_sha),
    )
    .await
}

async fn notify(
    orch: &Orchestrator,
    db: &LocalDb,
    intent: &MergeIntent,
    outcome: &str,
) -> Result<(), String> {
    let request = &intent.request;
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
    }
    Ok(outcome)
}

async fn observed_pr_change(
    orch: &Orchestrator,
    db: &LocalDb,
    intent: &MergeIntent,
) -> Result<Option<String>, String> {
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
            return Ok(Some(format!(
                "the forge reports the pull request is {}",
                snapshot.cache.state
            )))
        }
        PrState::Unpublished => return Err("The published PR state could not be confirmed".into()),
        PrState::Open => {}
    }
    let forge_head = snapshot
        .github_head
        .as_deref()
        .filter(|head| !head.is_empty())
        .ok_or_else(|| "The forge has not confirmed the published head".to_owned())?;
    if forge_head != intent.request.head_sha {
        return Ok(Some(format!("the forge head changed to `{forge_head}`")));
    }
    Ok((snapshot.cache.mergeable == MergeableState::Conflicting)
        .then(|| "the pull request conflicts with its base".into()))
}

async fn live_readiness(
    orch: &Orchestrator,
    db: &LocalDb,
    intent: &MergeIntent,
) -> Result<Readiness, String> {
    let local = readiness(orch, db, intent).await?;
    if matches!(local, Readiness::Disarm(_)) {
        return Ok(local);
    }
    Ok(observed_pr_change(orch, db, intent)
        .await?
        .map_or(local, Readiness::Disarm))
}

async fn reconcile_locked(
    orch: &Orchestrator,
    db: &LocalDb,
    mr_id: &str,
    response_run_id: Option<&str>,
) -> Result<Option<String>, String> {
    let Some(mut intent) = merge_intents::get(db, mr_id).await? else {
        return Ok(None);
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
        MergeIntentState::Armed => match live_readiness(orch, db, &intent).await? {
            Readiness::Waiting(waiting_on) => {
                return Ok(Some(
                    ArmedMergeStatus {
                        head_sha: request.head_sha.clone(),
                        waiting_on,
                    }
                    .to_string(),
                ));
            }
            Readiness::Disarm(reason) => {
                format!("Merge for `{}` disarmed: {reason}.", request.head_sha)
            }
            Readiness::Ready => {
                let attribution = match (
                    request.actor_kind.as_str(),
                    request.actor_identity.as_deref(),
                    request.surface.as_str(),
                ) {
                    ("agent", Some(home), "agent-resource-write") => {
                        PrResolutionAttribution::agent(home.to_owned())
                    }
                    ("operator-ui", None, "operator-ui") => PrResolutionAttribution::operator_ui(),
                    _ => return Err("The armed merge has unrecognized attribution".into()),
                };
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
    let lock = shared_keyed_lock(&INTENT_LOCKS, mr_id.to_owned());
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
                    OR producer.execution_id = changed.execution_id)",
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
