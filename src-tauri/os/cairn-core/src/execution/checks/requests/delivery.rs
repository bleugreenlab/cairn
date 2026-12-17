//! How a check request's outcome reaches whoever is waiting for it.
//!
//! An agent that files a request has two ways to learn its outcome, and needs
//! no call for the second: stay in its turn with a `waitFor` on the request, or
//! end the turn and be woken with the outcome. Filing arms the requester a
//! one-shot settle wake on the request's address (the same row a `not_placed`
//! checks wait hands its waiter, see `orchestrator/wakes/checks.rs`), and the
//! settlement routes one notice to every subscriber of that address.
//!
//! A requester parked in a `waitFor` on the request at the moment it settles is
//! answered by the wait, so its settle wake is withdrawn then rather than when
//! the wait armed: a wait abandoned before the settlement leaves the wake in
//! place, and the outcome still arrives. Anyone else follows a request with
//! `{subscribe:{kind:"checks", ref:<request URI>}}` on `cairn:~/wakes`, which
//! fires at once for a request already settled.
//!
//! Every notice is keyed by the request's address, so a recipient holds one
//! delivery receipt for it however many times the settlement is routed: a
//! replayed settle, the subscribe-time fire, or the boot pass that re-routes a
//! settlement whose routing a restart cut off.

use std::sync::Arc;

use super::{
    load_request, load_request_by_segment, request_answer, request_db, verdict_words,
    CheckRequestAnswer, CheckRequestRow,
};
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{LocalDb, RowExt};

/// The cadence of a request an agent or the operator filed through
/// `cairn:~/checks` or `cairn check run`, as opposed to one a cadence filed.
pub(crate) const REQUESTED_CADENCE: &str = "requested";

/// How many failing tests a notice names before pointing at the observation.
const FAILING_SHOWN: usize = 10;

/// Arm the requester of a request it filed itself a wake for the request's
/// settlement. A cadence's own requests (write, handoff, carried) report
/// through their cadence, and an operator's has no job to wake.
pub(super) async fn arm_requester_wake(
    orch: &Orchestrator,
    cadence: Option<&str>,
    requester_job_id: Option<&str>,
    uri: &str,
) {
    let (Some(REQUESTED_CADENCE), Some(job_id)) = (cadence, requester_job_id) else {
        return;
    };
    if let Err(error) = crate::orchestrator::wakes::hand_settle_wake_to(orch, job_id, uri).await {
        log::warn!("check request {uri}: its requester's settle wake was not armed ({error})");
    }
}

/// Whether the request's requester is parked in a `waitFor` that includes it:
/// then the wait's result is the requester's delivery. An unreadable answer
/// is `false`, preferring a second notice to none.
pub(super) async fn requester_parked(orch: &Orchestrator, row: &CheckRequestRow) -> bool {
    let Some(job_id) = row.requester_job_id.as_deref() else {
        return false;
    };
    let Ok(db) = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id).await else {
        return false;
    };
    match db
        .query_all(
            "SELECT condition_json FROM agent_waits
              WHERE job_id=?1 AND state IN ('pending','resolving')",
            (job_id.to_string(),),
            |row| row.opt_text(0),
        )
        .await
    {
        Ok(conditions) => conditions
            .iter()
            .flatten()
            .any(|condition| waits_on(condition, &row.id)),
        Err(error) => {
            log::warn!(
                "check request {}: could not read whether its requester waits on it ({error})",
                row.id
            );
            false
        }
    }
}

/// Whether a stored wait condition is a checks wait that includes `request_id`.
fn waits_on(condition_json: &str, request_id: &str) -> bool {
    let Ok(condition) = serde_json::from_str::<serde_json::Value>(condition_json) else {
        return false;
    };
    condition["kind"] == "check_requests"
        && condition["ids"]
            .as_array()
            .is_some_and(|ids| ids.iter().any(|id| id == request_id))
}

/// Tell every subscriber of a settled request how it ended. When its requester
/// is parked on it, the requester's settle wake is withdrawn first: the wait
/// is its delivery.
pub(super) async fn announce(
    orch: &Orchestrator,
    db: &LocalDb,
    row: &CheckRequestRow,
    answer: &CheckRequestAnswer,
    requester_parked: bool,
) {
    let project_key = match db
        .query_opt_text(
            "SELECT key FROM projects WHERE id=?1",
            (row.project_id.clone(),),
        )
        .await
    {
        Ok(Some(project_key)) => project_key,
        Ok(None) => return,
        Err(error) => {
            log::warn!(
                "check request {} settled: project key unreadable, no settle wake routed ({error})",
                row.id
            );
            return;
        }
    };
    let uri = row.uri(&project_key);
    if let (true, Some(job_id)) = (requester_parked, row.requester_job_id.as_deref()) {
        crate::orchestrator::wakes::take_settle_wake_back(orch, job_id, &uri).await;
    }
    // A settled request has nothing more to say while open.
    crate::orchestrator::wakes::retire_check_request_notices(orch, &uri).await;
    if !crate::orchestrator::wakes::check_request_watched(orch, &uri).await {
        return;
    }
    let notice = settled_notice(db, &uri, row, answer).await;
    crate::orchestrator::wakes::route_check_request_settled(orch, &uri, notice).await;
}

/// Take back the settle wake filing armed for a requester that is ending: its
/// issue resolved, or the node was stopped. Routing drops a notice to such a
/// recipient without consuming its one-shot row, so without this the row
/// would outlive the job, and the boot pass would re-route it at every start.
pub(super) async fn retire_requester_wake(
    orch: &Orchestrator,
    db: &LocalDb,
    row: &CheckRequestRow,
) {
    let Some(job_id) = row.requester_job_id.as_deref() else {
        return;
    };
    match db
        .query_opt_text(
            "SELECT key FROM projects WHERE id=?1",
            (row.project_id.clone(),),
        )
        .await
    {
        Ok(Some(project_key)) => {
            let uri = row.uri(&project_key);
            crate::orchestrator::wakes::take_settle_wake_back(orch, job_id, &uri).await;
            crate::orchestrator::wakes::retire_check_request_notices(orch, &uri).await;
        }
        Ok(None) => {}
        Err(error) => log::warn!(
            "check request {}: requester's settle wake not retired, project key unreadable ({error})",
            row.id
        ),
    }
}

/// Give back the settle wake [`retire_requester_wake`] took when the cancel it
/// made way for did not happen: the request is still open, and its requester
/// is still owed its outcome.
pub(super) async fn restore_requester_wake(
    orch: &Orchestrator,
    db: &LocalDb,
    row: &CheckRequestRow,
) {
    match db
        .query_opt_text(
            "SELECT key FROM projects WHERE id=?1",
            (row.project_id.clone(),),
        )
        .await
    {
        Ok(Some(project_key)) => {
            arm_requester_wake(
                orch,
                row.cadence.as_deref(),
                row.requester_job_id.as_deref(),
                &row.uri(&project_key),
            )
            .await
        }
        Ok(None) => {}
        Err(error) => log::warn!(
            "check request {}: requester's settle wake not restored, project key unreadable ({error})",
            row.id
        ),
    }
}

/// The one-word outcome a notice leads with. Only a recorded run of the check
/// is `passed`, `failed` or `unverified`; everything else says it has no
/// verdict.
fn outcome(answer: &CheckRequestAnswer) -> &'static str {
    use CheckRequestAnswer as A;
    match answer {
        A::Complete { result }
            if result.no_verdict.is_some() || result.placement_unmet.is_some() =>
        {
            "no verdict"
        }
        A::Complete { result } if result.passed && !result.verified => "unverified",
        A::Complete { result } if result.passed => "passed",
        A::Complete { .. } => "failed",
        A::Cancelled { .. } => "cancelled, no verdict",
        A::Lost { .. } => "lost, no verdict",
        A::RegenerationPending { .. } => "no verdict owed",
        A::ConflictsWithBase { .. } | A::Failed { .. } => "no verdict",
        A::Queued { .. } | A::Running { .. } | A::Parked { .. } => "not settled",
    }
}

/// The outcome and its words; an unverified answer's words already lead with
/// the outcome.
fn summary(answer: &CheckRequestAnswer) -> String {
    match outcome(answer) {
        "unverified" => verdict_words(answer),
        outcome => format!("{outcome}: {}", verdict_words(answer)),
    }
}

/// The notice a settled request's subscribers receive: suite, revision and
/// commit, the outcome in the words its read uses, test counts and failing
/// tests when a test runner recorded them, the machine, and where to read the
/// rest. A request no machine ever took names its refusals the way a
/// `not_placed` wait's answer does, from the request's own record.
pub(crate) async fn settled_notice(
    db: &LocalDb,
    uri: &str,
    row: &CheckRequestRow,
    answer: &CheckRequestAnswer,
) -> String {
    let answer = &super::judged_answer(db, &row.project_id, answer.clone()).await;
    let result = match answer {
        CheckRequestAnswer::Complete { result } => Some(result.as_ref()),
        _ => None,
    };
    let revision = row.revision_spec.as_deref().unwrap_or("its node's head");
    let commit = result
        .map(|result| result.commit_sha.as_str())
        .filter(|commit| !commit.is_empty())
        .or(row.commit_sha.as_deref());
    let at = commit
        .map(|commit| format!(" at `{}`", &commit[..commit.len().min(12)]))
        .unwrap_or_default();
    let mut out = format!(
        "[Check request settled] `{}` on `{revision}`{at} \u{2014} {}.",
        row.suite,
        summary(answer)
    );
    if let Some(carried) = carried_clause(db, row).await {
        out.push_str(&format!("\n{carried}"));
    }
    if let Some((note, _)) = super::answered::reuse_note(db, &row.project_id, &row.id).await {
        out.push_str(&format!("\nRecorded elsewhere: {note}."));
    }
    let observation_ref = result.and_then(|result| result.observation_ref.as_deref());
    let observation_id = result
        .and_then(|result| result.observation_id.clone())
        .or_else(|| row.observation_id.clone());
    if let Some(tests) = recorded_tests(db, &row.project_id, observation_id).await {
        out.push_str(&format!(
            "\nTests: {} passed, {} failed, {} skipped.",
            tests.passed, tests.failed, tests.skipped
        ));
        if !tests.failures.is_empty() {
            let shown: Vec<String> = tests
                .failures
                .iter()
                .take(FAILING_SHOWN)
                .map(|failure| format!("`{}`", failure.name))
                .collect();
            out.push_str(&format!("\nFailing: {}", shown.join(", ")));
            match tests.failures.len() - shown.len() {
                0 => out.push('.'),
                more => out.push_str(&format!(
                    ", and {more} more listed at {}.",
                    observation_ref.unwrap_or(uri)
                )),
            }
        }
    }
    let cancelled = matches!(answer, CheckRequestAnswer::Cancelled { .. });
    if cancelled {
        out.push_str("\nNothing runs it again unless it is filed again.");
    }
    let machine = result
        .and_then(|result| result.executor.as_ref())
        .map(|machine| format!("{} ({})", machine.name, machine.os))
        .or_else(|| row.executor.clone());
    match machine {
        Some(machine) => out.push_str(&format!("\nRan on {machine}.")),
        // Why no machine took a cancelled request is no longer anything its
        // reader can act on; the count says it was waiting.
        None if row.held_count > 0 && cancelled => out.push_str(&format!(
            "\nNo machine had taken it: {} refusals.",
            row.held_count
        )),
        None if row.held_count > 0 => {
            let reasons = row.placement_reasons();
            out.push_str(&format!(
                "\nNo machine took it: {} refusals{}.",
                row.held_count,
                if reasons.is_empty() {
                    String::new()
                } else {
                    format!(", the latest: {}", reasons.join("; "))
                }
            ));
        }
        None => {}
    }
    if let Some(observation_ref) = observation_ref {
        out.push_str(&format!("\nObservation: {observation_ref}."));
    }
    out.push_str(&format!("\nRead {uri} for its full answer."));
    out
}

/// The carry a request's capture made, when it moved a branch: the judged
/// commit is not the head the requester named, and the branch now stands there.
async fn carried_clause(db: &LocalDb, row: &CheckRequestRow) -> Option<String> {
    let capture =
        super::super::manual::recorded_request_capture(db, &row.project_id, &row.id).await?;
    let before = capture
        .head_before
        .as_deref()
        .filter(|_| capture.advanced)?;
    let short = |commit: &str| commit[..commit.len().min(12)].to_string();
    let onto = match (&capture.base_branch, &capture.base_commit) {
        (Some(branch), Some(commit)) => format!(" onto `{branch}` at `{}`", short(commit)),
        (Some(branch), None) => format!(" onto `{branch}`"),
        _ => String::new(),
    };
    Some(format!(
        "Carried: the capture carried `{}`{onto} before judging it: head `{}` became `{}`.",
        capture.revision,
        short(before),
        short(&capture.head_after)
    ))
}

/// The per-test result a recorded observation holds, when a test runner
/// produced it: a lint or typecheck parse carries no test counts.
async fn recorded_tests(
    db: &LocalDb,
    project_id: &str,
    observation_id: Option<String>,
) -> Option<crate::execution::check_parsers::ParsedCheckResult> {
    let observation_id = observation_id?;
    let json = db
        .query_opt(
            "SELECT verdict_result_json FROM check_result_observations WHERE project_id=?1 AND id=?2",
            (project_id.to_string(), observation_id),
            |row| row.opt_text(0),
        )
        .await
        .ok()
        .flatten()
        .flatten()?;
    let parsed: crate::execution::check_parsers::ParsedCheckResult =
        serde_json::from_str(&json).ok()?;
    parsed.is_test_runner().then_some(parsed)
}

/// Where one request no machine has taken stands, in the words of its own
/// record: what a `not_placed` wait answers with for it, and what the notice
/// to a filer that ended its turn says.
pub(crate) struct Unplaced {
    uri: String,
    suite: String,
    state: String,
    queued_for: String,
    refusals: i64,
    reasons: Vec<String>,
    pinned_to: Option<String>,
    latest_refusal_ago: Option<String>,
}

impl Unplaced {
    pub(crate) fn of(row: &CheckRequestRow, project_key: &str, now: i64) -> Self {
        use crate::execution::checks_status::human_duration;
        let ago = |at: i64| human_duration(now.saturating_sub(at).max(0) as u64);
        Self {
            uri: row.uri(project_key),
            suite: row.suite.clone(),
            state: row.state.clone(),
            queued_for: ago(row.queued_at_ms.unwrap_or(row.accepted_at_ms)),
            refusals: row.held_count,
            reasons: row.placement_reasons(),
            pinned_to: row.pinned_executor.clone(),
            latest_refusal_ago: row.held_at_ms.map(ago),
        }
    }

    pub(crate) fn uri(&self) -> &str {
        &self.uri
    }

    pub(crate) fn json(&self) -> serde_json::Value {
        let mut entry = serde_json::json!({
            "uri": self.uri,
            "suite": self.suite,
            "state": self.state,
            "queuedFor": self.queued_for,
            "refusals": self.refusals,
            "reasons": self.reasons,
            "text": self.sentence(),
        });
        if let Some(machine) = &self.pinned_to {
            entry["pinnedTo"] = serde_json::json!(machine);
        }
        if let Some(ago) = &self.latest_refusal_ago {
            entry["latestRefusalAgo"] = serde_json::json!(ago);
        }
        entry
    }

    /// One sentence: the request, how long it has queued, how often it was
    /// refused and why.
    pub(crate) fn sentence(&self) -> String {
        let pinned = self
            .pinned_to
            .as_deref()
            .map(|machine| format!(", pinned to {machine}"))
            .unwrap_or_default();
        let reasons = match self.reasons.as_slice() {
            [] => String::new(),
            reasons => format!("; the latest: {}", reasons.join("; ")),
        };
        format!(
            "No machine has taken {} (`{}`{pinned}), queued {}: {} refusals{reasons}.",
            self.uri, self.suite, self.queued_for, self.refusals
        )
    }
}

/// A check request an address names, with the database its row lives in.
pub struct AddressedRequest {
    /// Its canonical address.
    pub uri: String,
    pub project_id: String,
    pub db: Arc<LocalDb>,
    pub row: CheckRequestRow,
}

/// The check request `uri` names: `None` when `uri` is not a check request's
/// address, an error naming it when no such request exists.
pub async fn request_at(
    orch: &Orchestrator,
    uri: &str,
) -> Result<Option<AddressedRequest>, String> {
    let Some(cairn_uri::CairnResource::ProjectCheckRequest { project, id }) =
        cairn_uri::parse_uri(uri.trim().trim_end_matches('/'))
    else {
        return Ok(None);
    };
    let project_db = orch.db.for_project(&project).await;
    let project_id = cairn_core_base::run_context::project_id_by_key(&project_db, &project).await?;
    let db = request_db(orch, &project_id).await?;
    let (row, _) = load_request_by_segment(&db, &project_id, &id)
        .await?
        .ok_or_else(|| format!("no check request {id} in {project}"))?;
    Ok(Some(AddressedRequest {
        uri: row.uri(&project),
        project_id,
        db,
        row,
    }))
}

/// What a subscription to one request's settlement did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequestWatch {
    /// Armed; the settlement will fire it.
    Armed,
    /// The request had already settled; its notice is on its way.
    AlreadySettled,
}

/// Subscribe `job_id` to `request` reaching a terminal state: one-shot, and
/// fired at once when it already has.
pub async fn watch_request(
    orch: &Orchestrator,
    job_id: &str,
    created_by: &str,
    request: &AddressedRequest,
) -> Result<RequestWatch, String> {
    crate::orchestrator::wakes::subscribe_settle_wake(orch, job_id, &request.uri, created_by)
        .await?;
    // Read AFTER the row lands, so a settlement between the caller's read and
    // the subscription is still caught: its routing found no subscriber.
    let row = load_request(&request.db, &request.project_id, &request.row.id)
        .await?
        .unwrap_or_else(|| request.row.clone());
    if row.is_open() {
        return Ok(RequestWatch::Armed);
    }
    let answer = request_answer(orch, request.db.clone(), &row).await?;
    announce(orch, &request.db, &row, &answer, false).await;
    Ok(RequestWatch::AlreadySettled)
}

/// Route each settlement a restart cut off before its routing: a settled
/// request whose address still holds an armed one-shot settle wake. Receipts
/// keep a settlement that was routed before from being told twice.
pub(super) async fn announce_cut_off_settlements(orch: &Orchestrator) {
    let addresses = match orch
        .db
        .local
        .query_all(
            "SELECT DISTINCT source_ref FROM wake_subscriptions
              WHERE source_kind='condition' AND state='active' AND one_shot=1
                AND source_ref LIKE '%/check-requests/%'",
            (),
            |row| row.text(0),
        )
        .await
    {
        Ok(addresses) => addresses,
        Err(error) => {
            log::warn!("check request settle wakes cannot be read at boot: {error}");
            return;
        }
    };
    for uri in addresses {
        let request = match request_at(orch, &uri).await {
            Ok(Some(request)) if !request.row.is_open() => request,
            Ok(_) => continue,
            Err(error) => {
                log::debug!("settle wake on {uri} left armed at boot: {error}");
                continue;
            }
        };
        let answer = match request_answer(orch, request.db.clone(), &request.row).await {
            Ok(answer) => answer,
            Err(error) => {
                log::warn!("settle wake on {uri}: answer unreadable at boot ({error})");
                continue;
            }
        };
        let parked = requester_parked(orch, &request.row).await;
        announce(orch, &request.db, &request.row, &answer, parked).await;
    }
}

#[cfg(test)]
mod tests {
    use super::waits_on;

    /// A requested lint run's answer is judged as its observation is: the
    /// settle notice says what the run declared until its base's set lands,
    /// then the verdict that set gives, without a rerun.
    #[tokio::test]
    async fn a_requested_lint_answer_settles_as_its_observation_is_judged() {
        use crate::execution::lint_baseline::fixture;
        let db = crate::execution::cache::testing::cache_db().await;
        fixture::record_unverified_lint_observation(&db);
        let parsed = serde_json::from_value(serde_json::json!({
            "schemaVersion": 1, "parser": "rust-lint", "complete": true, "selection": "unknown",
            "passed": 0, "failed": 0, "skipped": 0, "failures": [], "unverified": fixture::REASON,
        }))
        .unwrap();
        let outcome = crate::execution::checks::CheckOutcome {
            left_running: None,
            consumer_guard: None,
            cancelled: None,
            name: "rust-lint".into(),
            passed: true,
            exit_code: Some(0),
            failure_kind: None,
            parsed: Some(parsed),
            output_tail: String::new(),
            cached: false,
            duration_ms: 1,
            suppressed_after: None,
            recorded: Some(crate::execution::cache::RecordedCheckObservation {
                id: "obs-lint".into(),
                number: 7,
                ran_at: 100,
                environment_fingerprint: "env-1".into(),
                executor_id: None,
                reusable: false,
            }),
            not_recorded: None,
        };
        let answer = super::CheckRequestAnswer::Complete {
            result: Box::new(
                crate::execution::checks::manual::manual_configured_check_result(
                    "rust-lint",
                    "cairn",
                    "head".into(),
                    "head-tree".into(),
                    "head-input".into(),
                    Some("bun run check:rust"),
                    outcome,
                ),
            ),
        };
        let observation = "cairn://p/cairn/check-observations/7";
        let judged = super::super::judged_answer(&db, "project-a", answer.clone()).await;
        assert_eq!(
            super::summary(&judged),
            format!(
                "unverified \u{2014} {} (fresh), {observation}",
                fixture::REASON
            )
        );
        fixture::land_clean_base(&db).await;
        let judged = super::super::judged_answer(&db, "project-a", answer).await;
        assert_eq!(
            super::summary(&judged),
            format!("failed: recorded failed (fresh), {observation}")
        );
    }

    /// A green whose run declared it unverified settles as `unverified —
    /// <reason>`, never `passed` (tenet 1529; cairn/9072's lint request).
    #[test]
    fn a_disowned_green_settles_as_unverified_in_its_own_words() {
        const REASON: &str = "no baseline for main tree e67e1b2a197b (no recorded result carries a finding set for its inputs)";
        let parsed = serde_json::from_value(serde_json::json!({
            "schemaVersion": 1, "parser": "rust-lint", "complete": true, "selection": "unknown",
            "passed": 0, "failed": 0, "skipped": 0, "failures": [], "unverified": REASON,
        }))
        .unwrap();
        let outcome = crate::execution::checks::CheckOutcome {
            left_running: None,
            consumer_guard: None,
            cancelled: None,
            name: "rust-lint".into(),
            passed: true,
            exit_code: Some(0),
            failure_kind: None,
            parsed: Some(parsed),
            output_tail: String::new(),
            cached: false,
            duration_ms: 1,
            suppressed_after: None,
            recorded: None,
            not_recorded: None,
        };
        let result = crate::execution::checks::manual::manual_configured_check_result(
            "rust-lint",
            "cairn",
            "head".into(),
            "tree".into(),
            "input".into(),
            Some("bun run check:rust"),
            outcome,
        );
        let answer = super::CheckRequestAnswer::Complete {
            result: Box::new(result),
        };
        assert_eq!(super::outcome(&answer), "unverified");
        assert_eq!(
            super::summary(&answer),
            format!("unverified \u{2014} {REASON} (fresh), not recorded")
        );
    }

    #[test]
    fn a_checks_wait_names_the_requests_it_waits_on() {
        let wait = r#"{"kind":"check_requests","uri":"cairn://p/prj/check-requests/7","project_id":"p","ids":["a","b"]}"#;
        assert!(waits_on(wait, "b"));
        assert!(!waits_on(wait, "c"));
        assert!(!waits_on(r#"{"kind":"duration"}"#, "a"));
        assert!(!waits_on("not json", "a"));
    }
}
