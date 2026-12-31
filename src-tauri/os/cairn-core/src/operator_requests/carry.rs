use cairn_common::authorization::ActBinding;
use cairn_common::requests::materiality::{
    carries_after_acceptance, compare, method_permits_carry, needs_reask, summary, Class, Current,
    Shown,
};
use cairn_common::requests::{
    CarriedFrom, CarryReason, HeldRunInputFailure, RequestAcceptance, RequestAttempt,
    RequestAttemptOutcome, RequestKind, RequestState,
};
use cairn_db::storage::requests as store;
use serde_json::json;

use super::registry::{self, ActorFacts};
use crate::orchestrator::Orchestrator;

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub enum Carry {
    Waiting(String),
    Carried(String),
    Reopened(String),
}

fn candidate(orch: &Orchestrator, attempt: &RequestAttempt) -> Result<(), String> {
    let accepted = &attempt.acceptance;
    let written = accepted
        .carried_from
        .as_ref()
        .map_or(accepted.accepted_at, |from| from.carried_at);
    if written >= orch.boot_at {
        return Err("written in this boot; no restart interrupted it".into());
    }
    if !matches!(attempt.state, RequestState::Accepted | RequestState::Acting) {
        return Err("the attempt is settled".into());
    }
    if accepted.kind == RequestKind::SecretSlot {
        return Err("a secret_slot supply is its own effect; there is nothing to carry".into());
    }
    if accepted.kind == RequestKind::CreateThread {
        return Err("a create_thread acceptance is dispatched or recovered by its own consumer, never carried".into());
    }
    if accepted.kind == RequestKind::SettingsChange {
        return Err("A settings approval is bound to one draft and cannot be carried".into());
    }
    if accepted.kind == RequestKind::CreateBucket {
        return Err("a create_bucket acceptance is dispatched or recovered by its own consumer, never carried".into());
    }
    if accepted.kind == RequestKind::ProjectPreferences {
        return Err("a project_preferences acceptance is dispatched or recovered by its own consumer, never carried".into());
    }
    if accepted.kind == RequestKind::SearchUpgrade {
        return Err("a search_upgrade acceptance is dispatched or settled by its own consumer, never carried".into());
    }
    let action = accepted
        .fenced_command
        .as_ref()
        .and_then(|fenced| fenced.act.declaration.as_ref())
        .is_some_and(|declared| declared.action.is_some());
    if action && attempt.claim_id.is_some() {
        return Err(
            "a claimed declared action is recovered by its start key, never carried".into(),
        );
    }
    Ok(())
}

fn waiting_for(orch: &Orchestrator, accepted: &RequestAcceptance) -> Option<String> {
    let fenced = accepted.fenced_command.as_ref()?;
    let executor_id = &fenced.act.executor_id;
    let ready = orch
        .fleet
        .attached_machines(cairn_fleet::unix_time_ms())
        .into_iter()
        .find(|machine| &machine.identity.executor_id == executor_id)
        .is_some_and(|machine| {
            machine.status == cairn_common::executor_protocol::ExecutorHealthStatus::Online
                && machine.advertisement.capabilities.containment.is_some()
        });
    (!ready).then(|| waiting_text(orch, executor_id))
}

fn waiting_text(orch: &Orchestrator, executor_id: &str) -> String {
    format!(
        "accepted; waiting for {} to come back",
        crate::fleet::management::public_name(orch, executor_id)
    )
}

async fn bound_facts(
    orch: &Orchestrator,
    accepted: &RequestAcceptance,
) -> Result<ActorFacts, String> {
    let row = store::get_facts_version(
        &orch.db.local,
        &accepted.request_ids[0],
        accepted.facts_version,
    )
    .await
    .map_err(|error| error.to_string())?
    .ok_or("the facts this acceptance bound are no longer stored")?;
    let mut facts: ActorFacts = serde_json::from_value(row.document)
        .map_err(|error| format!("the bound facts are unreadable: {error}"))?;
    facts.candidate_commit = accepted.candidate_commit.clone();
    facts.base_commit = accepted.base_commit.clone();
    facts.policy_project_id = accepted.policy_project_id.clone();
    facts.drain = accepted.drain.clone();
    facts.fenced_command = accepted.fenced_command.clone();
    Ok(facts)
}

async fn reopen(
    orch: &Orchestrator,
    attempt: &RequestAttempt,
    why: String,
) -> Result<Carry, String> {
    settle_unstarted(orch, attempt, why)
        .await
        .map(Carry::Reopened)
}

pub(crate) async fn settle_unstarted(
    orch: &Orchestrator,
    attempt: &RequestAttempt,
    why: String,
) -> Result<String, String> {
    settle_unstarted_for(orch, attempt, why, None).await
}

async fn settle_unstarted_for(
    orch: &Orchestrator,
    attempt: &RequestAttempt,
    why: String,
    failure: Option<HeldRunInputFailure>,
) -> Result<String, String> {
    candidate(orch, attempt)?;
    let why = super::scrub_text(why);
    let accepted = &attempt.acceptance;
    let receipt = format!("carry:{}", accepted.attempt_id);
    let mut report = json!({"phase": "carry", "error": why});
    if let Some(failure) = failure {
        report["evidence"] = json!({
            "ran":false,"output":"","notRunReason":failure,
            "cellAttemptId":accepted.attempt_id,"detail":why,
        });
    }
    let report = super::scrub_document(report);
    match attempt.claim_id.as_deref() {
        Some(claim) => store::report_request(
            &orch.db.local,
            &accepted.attempt_id,
            claim,
            &receipt,
            RequestAttemptOutcome::Failed,
            report,
            true,
            super::now(),
        )
        .await
        .map(|_| ()),
        None => store::fail_unclaimed_request(
            &orch.db.local,
            &attempt.authorization_event_id,
            accepted,
            &receipt,
            report,
            super::now(),
        )
        .await
        .map(|_| ()),
    }
    .map_err(|error| error.to_string())?;
    orch.fleet.finish_operator_act(&accepted.attempt_id);
    super::delivery::kick();
    if let Err(error) = super::refresh_facts(orch, &accepted.request_ids[0]).await {
        tracing::debug!(request_id = %accepted.request_ids[0], %error, "reopened request's facts could not be republished");
    }
    Ok(why)
}

#[doc(hidden)]
pub async fn evaluate(orch: &Orchestrator, attempt: &RequestAttempt) -> Result<Carry, String> {
    candidate(orch, attempt)?;
    let accepted = &attempt.acceptance;
    let resolution =
        super::resolution::reconcile_target(orch, accepted.kind, accepted.target.as_deref())
            .await?;
    let current_attempt = store::get_attempt(&orch.db.local, &attempt.id)
        .await
        .map_err(|error| error.to_string())?;
    if current_attempt.as_ref() != Some(attempt) {
        return Err("the attempt changed while reconciling its filing issue".into());
    }
    if accepted.kind == RequestKind::FencedCommand
        && store::attempt_granted(&orch.db.local, &accepted.attempt_id)
            .await
            .map_err(|error| error.to_string())?
    {
        return Err("a machine may have been sent this act; it is recovered, never carried".into());
    }
    let adapter = super::consumer(orch, accepted.kind).await?;
    if let Some(waiting) = waiting_for(orch, accepted) {
        return Ok(Carry::Waiting(waiting));
    }
    let request = store::get_request(&orch.db.local, &accepted.request_ids[0])
        .await
        .map_err(|error| error.to_string())?
        .ok_or("the request is gone")?;
    if resolution.is_some() {
        if let Err((failure, detail)) =
            super::fenced_command::recover_legacy_inputs(orch, accepted).await
        {
            if failure == HeldRunInputFailure::TemporarySyncFailure {
                return Err(detail);
            }
            return settle_unstarted_for(orch, attempt, detail, Some(failure))
                .await
                .map(Carry::Reopened);
        }
    }
    let current = if let Some(held) = store::held_run_inputs(&orch.db.local, &attempt.id)
        .await
        .map_err(|error| error.to_string())?
    {
        if let Some(expected) = held.scratch {
            let scratch = crate::node_scratch::owner::load(&orch.db.local, &expected.id)
                .await
                .map_err(|error| error.to_string())?;
            let pinned = store::has_accepted_scratch_snapshot(&orch.db.local, &attempt.id)
                .await
                .map_err(|error| error.to_string())?;
            let refused = match scratch.filter(|scratch| scratch.closed_at.is_none()) {
                None => Some((
                    HeldRunInputFailure::ScratchMissing,
                    "The accepted scratch no longer exists",
                )),
                Some(scratch)
                    if !pinned
                        && (!scratch.matches_head(expected.head.as_deref())
                            || scratch.head_seq != expected.sequence) =>
                {
                    Some((
                        HeldRunInputFailure::ScratchChanged,
                        "The accepted scratch has changed",
                    ))
                }
                Some(_) => None,
            };
            if let Some((failure, detail)) = refused {
                return settle_unstarted_for(orch, attempt, detail.into(), Some(failure))
                    .await
                    .map(Carry::Reopened);
            }
        }
        super::fenced_command::facts_for_held_inputs(
            orch,
            accepted.target.as_deref(),
            accepted
                .fenced_command
                .as_ref()
                .and_then(|act| act.scratch_head.clone()),
        )
    } else {
        adapter
            .facts(orch, Some(&request.id), accepted.target.as_deref())
            .await
    };
    let current = match current {
        Ok(facts) => facts,
        Err(why) => return reopen(orch, attempt, format!("{why}; nothing ran")).await,
    };
    let shown = bound_facts(orch, accepted).await?;
    let uncovered = super::uncovered_commits(orch, &request, &current, adapter.as_ref()).await;
    let changes = compare(
        accepted.kind,
        &Shown {
            facts: &shown,
            unavailable: None,
            revision: accepted.revision,
        },
        &Current {
            facts: &current,
            unavailable: None,
            revision: accepted.revision,
            uncovered_commits: &uncovered,
        },
    );
    if changes.iter().any(|change| change.class == Class::Frozen) {
        return reopen(
            orch,
            attempt,
            "the act measured now differs from the request's frozen act; nothing ran".into(),
        )
        .await;
    }
    if needs_reask(&changes) {
        return reopen(
            orch,
            attempt,
            format!(
                "{} while the runner was down; nothing ran. The card is current; accept again",
                summary(&changes)
            ),
        )
        .await;
    }
    if let Err(why) = carries_after_acceptance(accepted.kind, &changes)
        .and_then(|()| method_permits_carry(&accepted.appearance, &changes))
    {
        return reopen(orch, attempt, why).await;
    }
    let root = accepted
        .carried_from
        .as_ref()
        .map_or(attempt.authorization_event_id.clone(), |from| {
            from.root_authorization_event_id.clone()
        });
    let child = RequestAcceptance {
        attempt_id: uuid::Uuid::new_v4().to_string(),
        binding: ActBinding::fresh(&registry::act_digest(
            accepted.kind,
            accepted.target.as_deref(),
            current.fenced_command.as_ref(),
            accepted.upstream_contribution.as_ref(),
            accepted.upstream_contribution_open.as_ref(),
        )),
        shown_facts_version: Some(accepted.facts_version),
        rebound: changes,
        candidate_commit: current.candidate_commit.clone(),
        base_commit: current.base_commit.clone(),
        policy_project_id: current.policy_project_id.clone(),
        drain: current.drain.clone(),
        fenced_command: current.fenced_command.clone(),
        chained_from: None,
        carried_from: Some(CarriedFrom {
            parent_attempt_id: accepted.attempt_id.clone(),
            parent_authorization_event_id: attempt.authorization_event_id.clone(),
            parent_binding_digest: accepted.binding.digest.clone(),
            root_authorization_event_id: root,
            reason: CarryReason::RunnerRestart,
            carried_at: super::now(),
        }),
        ..accepted.clone()
    };
    let carried = store::carry_attempt(
        &orch.db.local,
        attempt.claim_id.as_deref(),
        &child,
        super::now(),
    )
    .await
    .map_err(|error| error.to_string())?;
    orch.fleet.finish_operator_act(&accepted.attempt_id);
    super::delivery::kick();
    tracing::info!(
        parent = %accepted.attempt_id,
        child = %carried.id,
        "carried an accepted operator request across the runner restart"
    );
    Ok(Carry::Carried(carried.id))
}

#[doc(hidden)]
pub async fn evaluate_gated(
    orch: &Orchestrator,
    attempt: &RequestAttempt,
) -> Result<Carry, String> {
    let _gate = orch.operator_requests.carry_gate().lock().await;
    let attempt = store::get_attempt(&orch.db.local, &attempt.id)
        .await
        .map_err(|error| error.to_string())?
        .ok_or("the attempt is gone")?;
    evaluate(orch, &attempt).await
}

#[doc(hidden)]
pub async fn sweep(orch: &Orchestrator) -> Result<(), String> {
    let candidates = store::carry_candidates(&orch.db.local, orch.boot_at)
        .await
        .map_err(|error| error.to_string())?;
    for attempt in candidates {
        match evaluate_gated(orch, &attempt).await {
            Ok(Carry::Waiting(_)) => {}
            Ok(outcome) => {
                tracing::info!(attempt = %attempt.id, ?outcome, "operator request carry evaluated");
            }
            Err(error) => {
                let error = super::scrub_text(error);
                tracing::warn!(attempt = %attempt.id, %error, "operator request carry evaluation wrote nothing");
            }
        }
    }
    Ok(())
}

pub(crate) async fn waiting(
    orch: &Orchestrator,
    request: &cairn_common::requests::OperatorRequest,
) -> Option<String> {
    let current = request.current_attempt.as_deref()?;
    let attempt = request.attempts.iter().find(|a| a.id == current)?;
    candidate(orch, attempt).ok()?;
    if store::attempt_granted(&orch.db.local, &attempt.id)
        .await
        .unwrap_or(true)
    {
        return None;
    }
    waiting_for(orch, &attempt.acceptance)
}
