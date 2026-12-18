//! A run request whose accepted command has not started tells its filers so,
//! once, at the bound a check request no machine has taken tells its filer
//! ([`NOT_PLACED_BOUND_MS`]): queued for a machine, or held by one that is
//! still preparing it (a command that sets cargo's jobs waits there to run
//! alone). Nothing about the request changes when the bound passes.
//!
//! A filer whose call is parked on the request has that wait answered with
//! the notice, and the request's outcome handed back to a wake at its home,
//! exactly as an abandoned wait's is. Any other active filer is sent the
//! notice as a message, keyed so it arrives at most once.

use std::collections::HashSet;
use std::sync::{LazyLock, Mutex};
use std::time::Duration;

use cairn_db::storage::requests as store;

use crate::execution::checks::requests::NOT_PLACED_BOUND_MS;
use crate::fleet::OperatorActStanding;
use crate::orchestrator::Orchestrator;
use crate::runs::durable_suspend;

/// How often an act its machine has claimed but not yet reported preparing
/// or running is looked at again once the bound has passed.
const RECHECK: Duration = Duration::from_secs(30);

/// Attempts whose filers were told this process; the message key keeps a
/// non-parked filer's notice once across a restart.
static TOLD: LazyLock<Mutex<HashSet<String>>> = LazyLock::new(|| Mutex::new(HashSet::new()));

/// Hold while the attempt runs; resolves once it has decided, past the bound,
/// whether the command has started. Raced against the whole attempt, never
/// awaited alone. Only the decision races: delivery, once decided, is its own
/// task ([`spawn_tell`]), so the attempt ending mid-delivery cannot leave an
/// outcome handed back with its parked call unanswered. `accepted_at` is the
/// acceptance's own time (seconds), so time spent before submission counts
/// toward the bound.
pub(crate) async fn watch(
    orch: &Orchestrator,
    request_id: &str,
    attempt_id: &str,
    accepted_at: i64,
) {
    let accepted_ms = accepted_at.saturating_mul(1000);
    let due = accepted_ms.saturating_add(NOT_PLACED_BOUND_MS);
    let now = chrono::Utc::now().timestamp_millis();
    tokio::time::sleep(Duration::from_millis(due.saturating_sub(now).max(0) as u64)).await;
    loop {
        match orch.fleet.operator_act_standing(attempt_id) {
            Some((standing, executor_id, _)) if standing.not_started() => {
                let machine = orch.fleet.executor_name_for_text(&executor_id);
                spawn_tell(
                    orch.clone(),
                    request_id.to_string(),
                    attempt_id.to_string(),
                    machine,
                    standing,
                    accepted_ms,
                );
                return;
            }
            Some((OperatorActStanding::Claimed { .. }, ..)) => {}
            _ => return,
        }
        tokio::time::sleep(RECHECK).await;
    }
}

/// The notice: where the command stands, in the fleet's words.
pub(crate) fn notice(
    uri: &str,
    machine: &str,
    standing: &OperatorActStanding,
    accepted_ms: i64,
    now_ms: u64,
) -> String {
    let account = standing
        .not_started_account(now_ms)
        .unwrap_or_else(|| "its command has not started".into());
    let accepted = chrono::DateTime::from_timestamp_millis(accepted_ms)
        .map(|at| at.format("%H:%MZ").to_string())
        .unwrap_or_else(|| "an unknown time".into());
    super::scrub_text(format!(
        "[Run request not started] {uri} on {machine}: {account}. The operator accepted it at {accepted}; it stays queued, and its outcome wakes you when it settles. Read {uri} for where it stands; do not file it again."
    ))
}

/// [`tell`], owned by a task of its own rather than by whoever decided it.
pub(crate) fn spawn_tell(
    orch: Orchestrator,
    request_id: String,
    attempt_id: String,
    machine: String,
    standing: OperatorActStanding,
    accepted_ms: i64,
) -> tokio::task::JoinHandle<()> {
    cairn_common::task::spawn(async move {
        tell(
            &orch,
            &request_id,
            &attempt_id,
            &machine,
            &standing,
            accepted_ms,
        )
        .await
    })
}

/// Tell every active filer of `request_id` once that attempt `attempt_id`'s
/// command has not started. Every message and hand-back is written before
/// any parked call is answered.
///
/// A parked call is taken from its ordinary resolver first: its resolver
/// guard is claimed and the wait re-read as still pending before its
/// outcome is handed back. One whose outcome is already being delivered is
/// left to that delivery and sent nothing. One the guard holds defers its
/// ordinary resolution to this one, so an outcome landing mid-delivery
/// arrives once, through the wake the hand-back wrote.
pub(crate) async fn tell(
    orch: &Orchestrator,
    request_id: &str,
    attempt_id: &str,
    machine: &str,
    standing: &OperatorActStanding,
    accepted_ms: i64,
) {
    if !TOLD.lock().unwrap().insert(attempt_id.to_string()) {
        return;
    }
    let request = match store::get_request(&orch.db.local, request_id).await {
        Ok(Some(request)) => request,
        Ok(None) => return,
        Err(error) => {
            log::warn!(
                "run request {request_id}: not-started notice not sent, unreadable ({error})"
            );
            return;
        }
    };
    let now_ms = chrono::Utc::now().timestamp_millis().max(0) as u64;
    let text = notice(&request.uri, machine, standing, accepted_ms, now_ms);
    let parked = durable_suspend::pending_operator_request_waits(&orch.db.local, request_id)
        .await
        .unwrap_or_else(|error| {
            log::warn!(
                "run request {}: parked waits unreadable ({error})",
                request.uri
            );
            Vec::new()
        });
    let mut answered = Vec::new();
    let mut answered_runs = HashSet::new();
    for record in parked {
        // Its call is answered, by this notice or by an outcome already on
        // its way: either way it gets no separate message.
        answered_runs.insert(record.run_id.clone());
        let Some(guard) = durable_suspend::claim_resolver(orch, &record.id) else {
            continue;
        };
        let handed = match cairn_core_base::run_context::lookup_home_uri_by_run_id(
            &orch.db.local,
            &record.run_id,
        )
        .await
        {
            // The hand-back and the wait's answer are one write.
            Ok(home) => {
                durable_suspend::resolve_with_hand_back(&orch.db.local, &record, &home, &text).await
            }
            Err(error) => Err(error),
        };
        match handed {
            Ok(true) => answered.push((record, guard)),
            // No longer pending: something else answered it.
            Ok(false) => {}
            Err(error) => {
                log::warn!(
                    "run request {}: wait {} kept, its outcome could not be handed back ({error})",
                    request.uri,
                    record.id
                );
                answered_runs.remove(&record.run_id);
            }
        }
    }
    for requester in request.requesters.iter().filter(|requester| {
        requester.active
            && !requester.run_id.trim().is_empty()
            && !answered_runs
                .iter()
                .any(|run| cairn_common::requests::same_run(run, &requester.run_id))
    }) {
        let key = format!("not-started:{attempt_id}:{}", requester.id);
        if let Err(error) =
            super::delivery::notify_filer(orch, &requester.run_id, &key, &text).await
        {
            log::warn!(
                "run request {}: not-started notice to {} failed ({error})",
                request.uri,
                requester.origin_uri
            );
        }
    }
    for (record, guard) in answered {
        durable_suspend::drive_resolution_held(orch, &orch.db.local, &record, &text, &guard).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_notice_names_the_wait_the_acceptance_and_what_not_to_do() {
        let standing = OperatorActStanding::Waiting {
            since_ms: Some(0),
            wait: Some(
                "waiting to be placed since 1970-01-01T00:00:00Z (1200s); request r runs alone"
                    .into(),
            ),
        };
        let text = notice("cairn://requests/7", "local", &standing, 0, 1_200_000);
        assert!(text.starts_with("[Run request not started] cairn://requests/7 on local: no machine has taken it: it is waiting to be placed"), "{text}");
        assert!(text.contains("accepted it at 00:00Z"), "{text}");
        assert!(text.contains("do not file it again"), "{text}");

        let preparing = OperatorActStanding::Preparing {
            on: "local".into(),
            phase: cairn_common::executor_protocol::PreparationPhase::Waiting,
            detail: Some("for other compiles here to end: the command sets its own build jobs, so it runs alone".into()),
            since_ms: 0,
        };
        let text = notice("cairn://requests/7", "local", &preparing, 0, 60_000);
        assert!(
            text.contains("`local` is preparing it (waiting to start: for other compiles"),
            "{text}"
        );
        assert!(text.contains("the command has not started"), "{text}");
    }
}
