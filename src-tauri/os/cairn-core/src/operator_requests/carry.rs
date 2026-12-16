//! An accepted request that a runner restart interrupted before any machine
//! acted on it keeps its acceptance (tenet 1512).
//!
//! A candidate was accepted before this runner booted, never reached its
//! effect (a `fenced_command` whose `granted_at` is empty, or a rebuild or
//! lift-drain its consumer proves never launched), and is unsettled. The
//! restart moved facts the acceptance froze (the executor's boot generation,
//! at least), so the claim-time check refuses it as it stands. Instead of
//! failing it, [`evaluate`] measures the facts again in this boot and asks
//! the press's own question (`materiality::compare`): a change the operator
//! must read again reopens the request with the sentence that says so;
//! anything else is carried. A carry supersedes the attempt with a new one
//! the runner journals on the operator's behalf, bound to the facts measured
//! now and naming the root acceptance it continues (`CarriedFrom`), and
//! dispatches it like any accepted attempt. Nothing is written while the
//! machine has not come back, so the request simply waits, bounded by its own
//! timeout and the filer's withdrawal.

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

/// What [`evaluate`] did with one candidate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Carry {
    /// The machine the act runs on has not come back and been measured in
    /// this boot; nothing was written.
    Waiting(String),
    /// Superseded by the named attempt, which is queued for dispatch.
    Carried(String),
    /// Settled with nothing run, and the request reopened, saying why.
    Reopened(String),
}

/// Why an attempt is not a candidate, when it is not.
fn candidate(orch: &Orchestrator, attempt: &RequestAttempt) -> Result<(), String> {
    let accepted = &attempt.acceptance;
    // When this attempt was written: a carried one keeps its root's
    // `accepted_at` for expiry, so its own carry moment decides whether a
    // restart has interrupted it since.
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
    // Its birth commits with its report, so an unclaimed acceptance is
    // dispatched as it stands and a claimed one is finished by its own
    // recovery under the same claim: neither needs a new attempt.
    if accepted.kind == RequestKind::CreateThread {
        return Err("a create_thread acceptance is dispatched or recovered by its own consumer, never carried".into());
    }
    if accepted.kind == RequestKind::CreateBucket {
        return Err("a create_bucket acceptance is dispatched or recovered by its own consumer, never carried".into());
    }
    // An unclaimed acceptance is dispatched as it stands, and a claimed one
    // is settled by its own recovery, which never reruns the rebuild.
    if accepted.kind == RequestKind::SearchUpgrade {
        return Err("a search_upgrade acceptance is dispatched or settled by its own consumer, never carried".into());
    }
    // A claimed action may already have started its publication under this
    // attempt's key; a carry's new attempt would start another.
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

/// Whether the act's machine has come back in this boot and advertised its
/// containment on the connection it holds now: the only facts a carry may
/// read. A fact from before the restart is never carried from.
fn waiting_for(orch: &Orchestrator, accepted: &RequestAcceptance) -> Option<String> {
    let fenced = accepted.fenced_command.as_ref()?;
    let executor_id = &fenced.act.executor_id;
    let ready = orch
        .fleet
        .inspect_executors(crate::fleet::unix_time_ms())
        .into_iter()
        .find(|inspection| &inspection.health.identity.executor_id == executor_id)
        .is_some_and(|inspection| {
            inspection.health.status
                == cairn_common::executor_protocol::ExecutorHealthStatus::Online
                && inspection
                    .health
                    .advertisement
                    .capabilities
                    .containment
                    .is_some()
        });
    (!ready).then(|| waiting_text(orch, executor_id))
}

fn waiting_text(orch: &Orchestrator, executor_id: &str) -> String {
    format!(
        "accepted; waiting for {} to come back",
        crate::fleet::management::public_name(orch, executor_id)
    )
}

/// The facts an acceptance bound: the card document of the version it bound,
/// with every typed field the acceptance froze laid over it.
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

/// Settle the interrupted attempt with nothing run and reopen its requests,
/// so the card shows the facts standing now beside `why`.
async fn reopen(
    orch: &Orchestrator,
    attempt: &RequestAttempt,
    why: String,
) -> Result<Carry, String> {
    settle_unstarted(orch, attempt, why)
        .await
        .map(Carry::Reopened)
}

/// Settle a candidate with nothing run (it never reached its effect), reopen
/// its requests and republish their facts. Returns the scrubbed reason.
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

/// Measure the candidate's facts again in this boot and carry it, reopen it,
/// or leave it waiting (see the module docs). `Err` means it is not a
/// candidate, or the evaluation itself failed and wrote nothing.
pub(crate) async fn evaluate(
    orch: &Orchestrator,
    attempt: &RequestAttempt,
) -> Result<Carry, String> {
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
            let refused = match scratch.filter(|scratch| scratch.closed_at.is_none()) {
                None => Some((
                    HeldRunInputFailure::ScratchMissing,
                    "The accepted scratch no longer exists",
                )),
                Some(scratch)
                    if scratch.head_commit != expected.head
                        || scratch.head_seq != expected.sequence =>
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
        // Remeasure the executor, not a reopened node's different input.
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

/// [`evaluate`] under the carry gate, re-reading the attempt once it is held
/// so an evaluation that waited never acts on a superseded read.
pub(crate) async fn evaluate_gated(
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

/// Evaluate every `fenced_command` candidate. Called once the restart's
/// adoptions are loaded, whenever an executor attaches or is re-measured, and
/// on the consumer's reconciliation pass; evaluations never overlap.
pub(crate) async fn sweep(orch: &Orchestrator) -> Result<(), String> {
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

/// What a request's read says while its interrupted acceptance waits for its
/// machine to come back, when it is waiting.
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
