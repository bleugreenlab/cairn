use std::sync::Arc;

use super::{
    load_request, load_request_by_segment, request_answer, request_db, verdict_words,
    CheckRequestAnswer, CheckRequestRow,
};
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{LocalDb, RowExt};

pub(crate) const REQUESTED_CADENCE: &str = "requested";

const FAILING_SHOWN: usize = 10;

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

pub(super) async fn awaited_by_another_job(
    orch: &Orchestrator,
    db: &LocalDb,
    row: &CheckRequestRow,
) -> Result<bool, String> {
    let requester = row.requester_job_id.as_deref();
    for waits in orch.db.all_dbs().await {
        let conditions = waits
            .query_all(
                crate::runs::durable_suspend::ORPHANED_PENDING_SQL,
                (super::now_ms(),),
                |row| Ok((row.text(1)?, row.text(6)?)),
            )
            .await
            .map_err(|error| format!("read who waits on check request {}: {error}", row.id))?;
        if conditions.iter().any(|(job_id, condition)| {
            Some(job_id.as_str()) != requester && waits_on(condition, &row.id)
        }) {
            return Ok(true);
        }
    }
    let Some(project_key) = db
        .query_opt_text(
            "SELECT key FROM projects WHERE id=?1",
            (row.project_id.clone(),),
        )
        .await
        .map_err(|error| error.to_string())?
    else {
        return Ok(false);
    };
    orch.db
        .local
        .query_opt(
            "SELECT 1 FROM wake_subscriptions
              WHERE source_kind='condition' AND source_ref=?1 AND state='active'
                AND job_id IS NOT ?2 LIMIT 1",
            (row.uri(&project_key), row.requester_job_id.clone()),
            |_| Ok(()),
        )
        .await
        .map(|watch| watch.is_some())
        .map_err(|error| format!("read who watches check request {}: {error}", row.id))
}

fn waits_on(condition_json: &str, request_id: &str) -> bool {
    let Ok(condition) = serde_json::from_str::<serde_json::Value>(condition_json) else {
        return false;
    };
    condition["kind"] == "check_requests"
        && condition["ids"]
            .as_array()
            .is_some_and(|ids| ids.iter().any(|id| id == request_id))
}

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
    } else if row.cancel_requested_by.as_deref().is_some_and(|by| {
        by.starts_with(super::TARGET_RESOLUTION_CANCEL)
            || by.starts_with(super::withdrawal::SUPERSEDED_HEAD_CANCEL)
    }) {
        // WHY: The target can resolve or advance between the request row's insertion and the filer's wake registration.
        arm_requester_wake(
            orch,
            row.cadence.as_deref(),
            row.requester_job_id.as_deref(),
            &uri,
        )
        .await;
    }
    crate::orchestrator::wakes::retire_check_request_notices(orch, &uri).await;
    if !crate::orchestrator::wakes::check_request_watched(orch, &uri).await {
        return;
    }
    let notice = settled_notice(db, &uri, row, answer).await;
    crate::orchestrator::wakes::route_check_request_settled(orch, &uri, notice).await;
}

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

fn summary(answer: &CheckRequestAnswer) -> String {
    match outcome(answer) {
        "unverified" => verdict_words(answer),
        outcome => format!("{outcome}: {}", verdict_words(answer)),
    }
}

#[doc(hidden)]
pub async fn settled_notice(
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

#[doc(hidden)]
pub struct Unplaced {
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
    #[doc(hidden)]
    pub fn of(row: &CheckRequestRow, project_key: &str, now: i64) -> Self {
        use cairn_core_base::duration::human_duration;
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

    #[doc(hidden)]
    pub fn json(&self) -> serde_json::Value {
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

    #[doc(hidden)]
    pub fn sentence(&self) -> String {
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

pub struct AddressedRequest {
    pub uri: String,
    pub project_id: String,
    pub db: Arc<LocalDb>,
    pub row: CheckRequestRow,
}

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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequestWatch {
    Armed,
    AlreadySettled,
}

pub async fn watch_request(
    orch: &Orchestrator,
    job_id: &str,
    created_by: &str,
    request: &AddressedRequest,
) -> Result<RequestWatch, String> {
    crate::orchestrator::wakes::subscribe_settle_wake(orch, job_id, &request.uri, created_by)
        .await?;
    // WHY: Read after subscribing so a settlement that raced the subscription cannot go
    // undelivered.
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

#[doc(hidden)]
pub async fn announce_cut_off_settlements(orch: &Orchestrator) {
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
            recorded: Some(cairn_domain::RecordedCheckObservation {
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
