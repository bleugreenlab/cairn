use std::sync::LazyLock;
use std::time::Duration;

use cairn_common::adjustment::Adjustment;
use cairn_common::callback_contract::INLINE_DURABLE_WAIT_BUDGET;
use cairn_common::executor_protocol::CommandStop;
use cairn_common::protocol::CallbackRequest;
use cairn_common::requests::{
    FencedCommandReport, FileOperatorRequest, FiledOperatorRequest, OperatorRequest,
    RequestAttemptOutcome, RequestKind, RequestState, RequestWithdrawal,
};
use cairn_db::storage::requests as store;
use serde_json::Value;
use tokio::sync::broadcast;

use crate::orchestrator::Orchestrator;
use crate::runs::durable_suspend::{self, Condition, Record};
use crate::runs::tool_use_correlation::{claim_tool_use_id, Claim};
use cairn_core_base::storage::LocalDb;

// WHY: The transcript's suspensionHandoff.ts recognizes this exact phrase and keeps the tool call in flight.
pub(crate) const REQUEST_WAIT_SUSPENDED_MARKER: &str =
    "Request wait suspended; the same write call will resume with the request's outcome.";

static CHANGES: LazyLock<broadcast::Sender<String>> = LazyLock::new(|| broadcast::channel(256).0);

pub(crate) fn request_changed(request_id: &str) {
    let _ = CHANGES.send(request_id.to_string());
}

pub(crate) fn wait_requested(payload: &Value) -> Result<bool, String> {
    cairn_common::blocking_append::request_filing_waits(payload)
}

#[derive(Debug)]
pub struct ParsedFiling {
    pub input: FileOperatorRequest,
    pub wait: bool,
    pub adjustments: Vec<Adjustment>,
}

pub fn split_filing(payload: &Value) -> Result<ParsedFiling, String> {
    let wait = wait_requested(payload)?;
    let mut filing = payload.clone();
    if let Some(object) = filing.as_object_mut() {
        object.remove("wait");
    }
    let mut adjustments = super::fenced_command::lift_filing(&mut filing)
        .map_err(|error| format!("Invalid request filing: {error}"))?;
    super::grant::lift_filing(&mut filing)
        .map_err(|error| format!("Invalid request filing: {error}"))?;
    super::upstream_contribution::lift_filing(&mut filing)
        .map_err(|error| format!("Invalid request filing: {error}"))?;
    adjustments.extend(cairn_common::secret_slot::lift_filing(&mut filing)?);
    let input = serde_json::from_value(filing)
        .map_err(|error| format!("Invalid request filing: {error}"))?;
    Ok(ParsedFiling {
        input,
        wait,
        adjustments,
    })
}

fn all_adjustments(filed: &FiledOperatorRequest, parsed: &[Adjustment]) -> Vec<Adjustment> {
    parsed.iter().chain(&filed.adjustments).cloned().collect()
}

pub fn fenced_timeout_line(timeout_ms: u64, filing: bool) -> String {
    let timeout = cairn_common::duration::format_timeout_ms(timeout_ms);
    let mut line = format!("Timeout: {timeout}.");
    if filing && timeout_ms < 10_000 {
        line.push_str(" Cell preparation counts toward this timeout; the command may time out before it starts.");
    }
    line
}

pub(super) fn with_timeout(mut text: String, request: &OperatorRequest, filing: bool) -> String {
    if request.kind == RequestKind::FencedCommand {
        if let Ok(act) = super::fenced_command::decode_act(request.target.as_deref()) {
            text.push('\n');
            text.push_str(&fenced_timeout_line(act.timeout_ms, filing));
        }
    }
    text
}

pub fn filed_summary(filed: &FiledOperatorRequest, adjustments: &[Adjustment]) -> String {
    let mut summary = format!(
        "{} operator request {}",
        if filed.created { "Filed" } else { "Joined" },
        filed.request.uri
    );
    summary = with_timeout(summary, &filed.request, true);
    if let Some(line) = super::fenced_command::read_alternative::reply_line(&filed.request) {
        summary.push('\n');
        summary.push_str(&line);
    }
    with_filing_details(summary, filed, adjustments)
}

fn with_filing_details(
    mut text: String,
    filed: &FiledOperatorRequest,
    adjustments: &[Adjustment],
) -> String {
    if let Some(notice) = &filed.scratch_notice {
        text.push('\n');
        text.push_str(notice);
    }
    cairn_common::adjustment::with_summary(text, &all_adjustments(filed, adjustments))
}

pub fn filed_reply(filed: &FiledOperatorRequest, adjustments: &[Adjustment]) -> (String, Value) {
    let request = &filed.request;
    let uri = &request.uri;
    let label = format!(
        "{uri} ({}, {})",
        request.kind.as_str(),
        request.state.as_str()
    );
    let head = if filed.created {
        format!("Filed {label}")
    } else {
        let others: std::collections::BTreeSet<&str> = request
            .requesters
            .iter()
            .filter(|requester| requester.active && requester.origin_uri != filed.origin_uri)
            .map(|requester| requester.origin_uri.as_str())
            .collect();
        if others.is_empty() {
            format!("Joined {label}, an existing request you had already filed")
        } else {
            format!(
                "Joined {label}, an existing request {} already waiting on",
                others.into_iter().collect::<Vec<_>>().join(", ")
            )
        }
    };
    let wake = if filed.wake_destination.is_empty() {
        "you"
    } else {
        filed.wake_destination.as_str()
    };
    let slot = || request.target.as_deref().unwrap_or("the requested slot");
    let body = match request.state {
        RequestState::Open => {
            let what = match request.kind {
                RequestKind::FencedCommand => {
                    let machine = request
                        .facts
                        .as_ref()
                        .and_then(|facts| facts.document.pointer("/executor/name"))
                        .and_then(Value::as_str)
                        .unwrap_or("its executor");
                    let alone = request
                        .facts
                        .as_ref()
                        .and_then(|facts| facts.document.pointer("/alone/sentence"))
                        .and_then(Value::as_str)
                        .map(|sentence| {
                            format!(
                                ". {sentence} {}",
                                super::fenced_command::ALONE_WAY_OUT
                                    .trim_end_matches('.')
                            )
                        })
                        .unwrap_or_default();
                    format!("waiting for the operator to accept it on {machine}{alone}")
                }
                RequestKind::Rebuild => "waiting for the operator to accept the rebuild".into(),
                RequestKind::LiftDrain => format!(
                    "waiting for the operator to accept lifting the drain on {}",
                    request.target.as_deref().unwrap_or("its executor")
                ),
                RequestKind::SecretSlot => format!(
                    "waiting for the operator to fill slot `{}`; only the slot's presence comes back, never a value",
                    slot()
                ),
                RequestKind::UpstreamContribution => {
                    "waiting for the operator to accept the act on the upstream pull request".into()
                }
                RequestKind::CreateThread => {
                    "the thread does not exist yet, and waits for the operator to accept it".into()
                }
                RequestKind::SearchUpgrade => {
                    "waiting for the operator to accept the search index upgrade".into()
                }
                RequestKind::SettingsChange => {
                    "for the operator to confirm the settings change".into()
                }
                RequestKind::CreateBucket => {
                    "the bucket does not exist yet, and waits for the operator to accept it".into()
                }
                RequestKind::ProjectPreferences => {
                    "the project preferences have not changed yet, and wait for the operator to accept the proposal".into()
                }
                RequestKind::Grant => {
                    "nothing is granted yet, and it waits for the operator to accept it; until then your runs cannot cite it".into()
                }
            };
            format!(
                "{what}. Its outcome wakes {wake} when it settles; read {uri} for its state, or withdraw it with patch {{withdraw:true}}."
            )
        }
        RequestState::Accepted | RequestState::Acting => format!(
            "the operator accepted it and it is under way. Its outcome wakes {wake} when it settles; read {uri} for its state."
        ),
        _ if request.kind == RequestKind::SecretSlot => format!(
            "slot `{}` is already filled; read {uri} for its presence, never a value.",
            slot()
        ),
        _ => format!("it has already settled; read {uri} for its outcome."),
    };
    let mut text = with_timeout(format!("{head}: {body}"), request, true);
    if let Some(line) = super::fenced_command::read_alternative::reply_line(request) {
        text.push('\n');
        text.push_str(&line);
    }
    let text = with_filing_details(text, filed, adjustments);
    let mut data = request_data(request);
    data["joined"] = Value::Bool(!filed.created);
    (text, data)
}

pub fn request_data(request: &OperatorRequest) -> Value {
    serde_json::json!({
        "uri": request.uri,
        "kind": request.kind.as_str(),
        "state": request.state.as_str(),
        "created": request.created_at,
    })
}

pub fn withdrawal_reply(
    result: &super::WithdrawalResult,
    adjustments: &[Adjustment],
) -> (String, Value) {
    let request = &result.request;
    let affected: Vec<_> = request
        .requesters
        .iter()
        .filter(|c| result.contribution_ids.contains(&c.id))
        .filter_map(|c| c.withdrawal.as_ref().map(|w| (c, w)))
        .collect();
    let mut data = request_data(request);
    data["withdrawals"] = serde_json::json!(affected
        .iter()
        .map(|(c, w)| serde_json::json!({
            "contributionId": c.id, "origin": c.origin_uri, "withdrawal": {
                "withdrawer_uri": w.withdrawer_uri,
                "withdrawer_home": w.withdrawer_home,
                "reason": w.reason,
                "at": w.at,
            },
        }))
        .collect::<Vec<_>>());
    let (contribution, withdrawal) = affected
        .first()
        .expect("successful withdrawal records attribution");
    let reason = withdrawal
        .reason
        .as_ref()
        .map(|reason| format!(" Reason: {reason}"))
        .unwrap_or_default();
    let text = format!(
        "Withdrew {}'s contribution to {} as {}. It can no longer be accepted. The request is {}.{reason}",
        contribution.origin_uri, request.uri, withdrawal.withdrawer_uri, request.state.as_str(),
    );
    (
        cairn_common::adjustment::with_summary(text, adjustments),
        data,
    )
}

pub async fn file_and_wait(
    orch: &Orchestrator,
    request: &CallbackRequest,
    payload: &Value,
) -> Result<(FiledOperatorRequest, String, String), String> {
    let parsed = split_filing(payload)?;
    let filed = super::file_for(orch, request, parsed.input, true).await?;
    let summary = filed_summary(&filed, &parsed.adjustments);
    let outcome = wait_for_filed(orch, request, &filed).await;
    Ok((filed, summary, outcome))
}

pub async fn wait_for_filed(
    orch: &Orchestrator,
    request: &CallbackRequest,
    filed: &FiledOperatorRequest,
) -> String {
    crate::callback::delivery::note_effect_landed(None, None);
    let baseline = settled_attempts(&filed.request);
    match hold_inline(
        orch,
        &filed.request.id,
        Some(&filed.contribution_id),
        &baseline,
        INLINE_DURABLE_WAIT_BUDGET,
    )
    .await
    {
        Ok(Some(settled)) => scrubbed_outcome(&settled, Some(&filed.contribution_id)),
        Ok(None) => match park(orch, request, filed, baseline.clone()).await {
            Ok(marker) => marker,
            Err(why) => not_waiting(orch, filed, &baseline, &why).await,
        },
        Err(error) => not_waiting(orch, filed, &baseline, &error).await,
    }
}

fn settled_attempts(request: &OperatorRequest) -> Vec<String> {
    request
        .attempts
        .iter()
        .filter(|attempt| attempt.outcome.is_some())
        .map(|attempt| attempt.id.clone())
        .collect()
}

fn reached(request: &OperatorRequest, contribution_id: Option<&str>, baseline: &[String]) -> bool {
    contribution_withdrawal(request, contribution_id).is_some()
        || store::outcome_reached(request, baseline)
}

fn contribution_withdrawal<'a>(
    request: &'a OperatorRequest,
    contribution_id: Option<&str>,
) -> Option<&'a RequestWithdrawal> {
    let contribution_id = contribution_id?;
    request
        .requesters
        .iter()
        .find(|c| c.request_id == request.id && c.id == contribution_id)?
        .withdrawal
        .as_ref()
}

#[doc(hidden)]
pub async fn hand_back(
    orch: &Orchestrator,
    run_id: &str,
    request_id: &str,
    contribution_id: Option<&str>,
    baseline: &[String],
) -> Result<Option<String>, String> {
    let legacy_home = if contribution_id.is_none() {
        Some(cairn_core_base::run_context::lookup_home_uri_by_run_id(&orch.db.local, run_id).await?)
    } else {
        None
    };
    store::hand_back_to_wake(
        &orch.db.local,
        request_id,
        contribution_id,
        legacy_home.as_deref(),
        baseline,
        chrono::Utc::now().timestamp(),
    )
    .await
    .map_err(|error| error.to_string())?;
    Ok(store::get_request(&orch.db.local, request_id)
        .await
        .map_err(|error| error.to_string())?
        .map(|request| request.uri))
}

pub(crate) fn abandoned_text(uri: Option<&str>, why: &str) -> String {
    let uri = uri.unwrap_or("the operator request");
    format!(
        "{why} The call no longer holds the outcome. A withdrawal is reported passively; any other outcome wakes this node when it settles (at once if it already has). Read {uri} for its state; do not file it again."
    )
}

async fn outcome_of(
    db: &LocalDb,
    request_id: &str,
    contribution_id: Option<&str>,
    baseline: &[String],
) -> Result<OperatorRequest, String> {
    // WHY: Subscribe before reading so a commit between the read and the first receive cannot be missed.
    let mut changes = CHANGES.subscribe();
    loop {
        let request = store::get_request(db, request_id)
            .await
            .map_err(|error| error.to_string())?
            .ok_or_else(|| format!("operator request {request_id} no longer exists"))?;
        if reached(&request, contribution_id, baseline) {
            return Ok(request);
        }
        loop {
            match changes.recv().await {
                Ok(changed) if changed == request_id => break,
                Ok(_) => {}
                Err(broadcast::error::RecvError::Lagged(_)) => break,
                Err(broadcast::error::RecvError::Closed) => {
                    return Err("request change signals stopped".into())
                }
            }
        }
    }
}

async fn hold_inline(
    orch: &Orchestrator,
    request_id: &str,
    contribution_id: Option<&str>,
    baseline: &[String],
    budget: Duration,
) -> Result<Option<OperatorRequest>, String> {
    match tokio::time::timeout(
        budget,
        outcome_of(&orch.db.local, request_id, contribution_id, baseline),
    )
    .await
    {
        Ok(outcome) => outcome.map(Some),
        Err(_) => Ok(None),
    }
}

#[doc(hidden)]
pub async fn trigger(
    orch: &Orchestrator,
    request_id: &str,
    contribution_id: Option<&str>,
    baseline: &[String],
) -> String {
    match outcome_of(&orch.db.local, request_id, contribution_id, baseline).await {
        Ok(settled) => scrubbed_outcome(&settled, contribution_id),
        Err(error) => super::scrub_text(format!(
            "The operator request could not be read for its outcome: {error}. Read the request for its decision and report."
        )),
    }
}

#[doc(hidden)]
pub async fn parked_trigger(orch: &Orchestrator, db: &LocalDb, record: &Record) -> String {
    let Condition::OperatorRequest {
        request_id,
        contribution_id,
        settled_attempts,
    } = &record.condition
    else {
        unreachable!("parked request trigger requires an operator request");
    };
    let recovered = if contribution_id.is_none() {
        legacy_parked_contribution(orch, db, record, request_id).await
    } else {
        None
    };
    trigger(
        orch,
        request_id,
        contribution_id.as_deref().or(recovered.as_deref()),
        settled_attempts,
    )
    .await
}

async fn legacy_parked_contribution(
    orch: &Orchestrator,
    wait_db: &LocalDb,
    record: &Record,
    request_id: &str,
) -> Option<String> {
    let request = store::get_request(&orch.db.local, request_id)
        .await
        .ok()??;
    let home = cairn_core_base::run_context::lookup_home_uri_by_run_id(wait_db, &record.run_id)
        .await
        .ok();
    let mut candidates = request.requesters.into_iter().filter(|c| {
        c.answered_by_call
            && c.request_id == request_id
            && c.created_at <= record.created / 1000
            && (cairn_common::requests::same_run(&c.run_id, &record.run_id)
                || home.as_deref() == Some(c.wake_destination.as_str()))
    });
    let candidate = candidates.next()?;
    candidates.next().is_none().then_some(candidate.id)
}

#[doc(hidden)]
pub async fn resolve_parked(orch: Orchestrator, db: std::sync::Arc<LocalDb>, record: Record) {
    let result = parked_trigger(&orch, &db, &record).await;
    durable_suspend::drive_resolution(&orch, &db, &record, &result, false).await;
}

async fn park(
    orch: &Orchestrator,
    request: &CallbackRequest,
    filed: &FiledOperatorRequest,
    baseline: Vec<String>,
) -> Result<String, String> {
    let (ctx, db) = cairn_core_base::run_context::lookup_run_routed(&orch.db, request).await?;
    let turn_id = orch
        .process_state
        .get_current_turn_id(&ctx.run_id)
        .ok_or("the filing call has no active turn to park")?;
    let session_id = durable_suspend::run_session(&db, &ctx.run_id)
        .await?
        .ok_or("the filing call has no active session")?;
    let tool_use_id = match request.tool_use_id.clone() {
        Some(id) => id,
        None => match claim_tool_use_id(&db, &ctx.run_id, &turn_id, files_a_request).await {
            Claim::One(id) => id,
            Claim::None => return Err("its write call could not be found in this turn".into()),
            Claim::Ambiguous(_) => return Err(
                "several identical write calls of this turn file requests, and answering one would risk answering another".into(),
            ),
        },
    };
    let record = Record {
        id: cairn_common::ids::mint_child(&ctx.run_id),
        job_id: ctx.job_id,
        run_id: ctx.run_id,
        session_id,
        turn_id,
        tool_use_id,
        condition: Condition::OperatorRequest {
            request_id: filed.request.id.clone(),
            contribution_id: Some(filed.contribution_id.clone()),
            settled_attempts: baseline,
        },
        deadline: None,
        created: chrono::Utc::now().timestamp_millis(),
    };
    let handoff = durable_suspend::suspend(orch, &db, &record).await?;
    let orch = orch.clone();
    cairn_common::task::spawn(async move {
        if !handoff.parked().await {
            log::warn!(
                "request wait {} was never parked; leaving it for startup reconciliation",
                record.id
            );
            return;
        }
        resolve_parked(orch, db, record).await;
    });
    Ok(REQUEST_WAIT_SUSPENDED_MARKER.to_string())
}

fn files_a_request(name: &str, input: &Value) -> bool {
    (name == "write" || name.ends_with("__write"))
        && input
            .get("changes")
            .and_then(Value::as_array)
            .is_some_and(|changes| {
                changes.iter().any(|item| {
                    use cairn_common::blocking_append::{
                        blocking_append_kind, waiting_settings_patch, BlockingKind,
                    };

                    let Some(target) = item.get("target").and_then(Value::as_str) else {
                        return false;
                    };
                    let mode = item.get("mode").and_then(Value::as_str);
                    let payload = item.get("payload");
                    (mode == Some("patch") && waiting_settings_patch(target, payload))
                        || blocking_append_kind(target, mode == Some("append"), payload)
                            == Some(BlockingKind::Requests)
                })
            })
}

async fn not_waiting(
    orch: &Orchestrator,
    filed: &FiledOperatorRequest,
    baseline: &[String],
    why: &str,
) -> String {
    let uri = &filed.request.uri;
    log::warn!("waiting filing of {uri} could not wait: {why}");
    if let Err(error) = store::hand_back_to_wake(
        &orch.db.local,
        &filed.request.id,
        Some(&filed.contribution_id),
        None,
        baseline,
        chrono::Utc::now().timestamp(),
    )
    .await
    {
        log::warn!("{uri} could not hand its outcome back to a wake: {error}");
    }
    super::scrub_text(with_timeout(
        format!(
            "Operator request {uri} was filed, but this call could not wait for it ({why}). A withdrawal is reported passively; any other outcome wakes {} when it settles.",
            filed.wake_destination
        ),
        &filed.request,
        true,
    ))
}

fn scrubbed_outcome(request: &OperatorRequest, contribution_id: Option<&str>) -> String {
    if let Some(withdrawal) = contribution_withdrawal(request, contribution_id) {
        return with_timeout(render_withdrawal(&request.uri, withdrawal), request, false);
    }
    super::scrub_text(render_outcome(request))
}

pub(crate) fn render_withdrawal(uri: &str, withdrawal: &RequestWithdrawal) -> String {
    let by = &withdrawal.withdrawer_uri;
    let reason = withdrawal
        .reason
        .as_deref()
        .map(|reason| format!(" Reason: {reason}"))
        .unwrap_or_default();
    super::scrub_text(format!(
        "Your contribution to operator request {uri} was withdrawn by {by}. It can no longer be accepted.{reason}"
    ))
}

#[doc(hidden)]
pub fn render_outcome(request: &OperatorRequest) -> String {
    with_timeout(render_outcome_body(request), request, false)
}

fn render_outcome_body(request: &OperatorRequest) -> String {
    let uri = &request.uri;
    if let Some(report) = request
        .report
        .as_ref()
        .filter(|r| r.get("resolution_edge").is_some())
    {
        if let Some(reason) = report.get("error").and_then(Value::as_str) {
            return format!("Operator request {uri}: the act did not run. {reason}");
        }
    }
    match request.state {
        RequestState::Declined => {
            let reason = request
                .report
                .as_ref()
                .and_then(|report| report.get("reason"))
                .and_then(Value::as_str)
                .unwrap_or("no reason was recorded");
            if request.kind == RequestKind::CreateThread {
                return format!(
                    "Operator request {uri} was declined by the operator; no thread was created. Their reason: {reason}"
                );
            }
            if request.kind == RequestKind::CreateBucket {
                return format!(
                    "Operator request {uri} was declined by the operator; no bucket was created. Their reason: {reason}"
                );
            }
            if request.kind == RequestKind::ProjectPreferences {
                return format!(
                    "Operator request {uri} was declined by the operator; the project preferences are unchanged. Their reason: {reason}"
                );
            }
            return format!(
                "Operator request {uri} was declined by the operator; nothing ran. Their reason: {reason}"
            );
        }
        RequestState::Withdrawn => {
            return format!("Operator request {uri} was withdrawn and can no longer be accepted.")
        }
        _ => {}
    }
    let Some((attempt, outcome)) = request
        .attempts
        .iter()
        .rev()
        .find_map(|attempt| attempt.outcome.as_ref().map(|outcome| (attempt, outcome)))
    else {
        return format!(
            "Operator request {uri} is {}; no attempt has reported an outcome.",
            request.state.as_str()
        );
    };
    let report = attempt.report.as_ref().or(request.report.as_ref());
    let evidence = report.and_then(|report| report.get("evidence"));
    if request.kind == RequestKind::SettingsChange {
        if *outcome == RequestAttemptOutcome::Done {
            return format!("Operator request {uri}: the settings were saved.");
        }
        let reason = evidence
            .and_then(|document| document.get("error"))
            .and_then(Value::as_str)
            .unwrap_or("The save did not complete");
        return format!("Operator request {uri}: the settings were not saved. {reason}");
    }
    if request.kind == RequestKind::CreateThread {
        let thread = evidence
            .and_then(|evidence| evidence.pointer("/thread/uri"))
            .and_then(Value::as_str);
        let error = report
            .and_then(|report| report.pointer("/evidence/error").or(report.get("error")))
            .and_then(Value::as_str);
        let mut text = match (outcome, thread, error) {
            (RequestAttemptOutcome::Done, Some(thread), _) => format!(
                "Operator request {uri} is done: the operator accepted it, and the thread {thread} now exists."
            ),
            (_, _, Some(error)) => format!(
                "Operator request {uri} {}; no thread was created. Reason: {error}",
                outcome_phrase(outcome)
            ),
            _ => format!("Operator request {uri} {}.", outcome_phrase(outcome)),
        };
        if request.state == RequestState::Open {
            text.push_str("\nThe request reopened: the thread is created only if the operator accepts it again.");
        }
        return text;
    }
    if request.kind == RequestKind::ProjectPreferences {
        if *outcome == RequestAttemptOutcome::Done {
            return format!(
                "Operator request {uri} is done: the operator accepted it, and the project preferences are saved. Agents read them from their next launch."
            );
        }
        let reason = report
            .and_then(|report| report.pointer("/evidence/error").or(report.get("error")))
            .and_then(Value::as_str)
            .unwrap_or("the save did not complete");
        return format!(
            "Operator request {uri} {}; the project preferences are unchanged. Reason: {reason}",
            outcome_phrase(outcome)
        );
    }
    if request.kind == RequestKind::CreateBucket {
        let name = evidence
            .and_then(|evidence| evidence.pointer("/bucket/name"))
            .and_then(Value::as_str);
        let home = super::create_bucket::decode_act(request.target.as_deref())
            .map(|act| act.thread_home)
            .ok();
        let error = report
            .and_then(|report| report.pointer("/evidence/error").or(report.get("error")))
            .and_then(Value::as_str);
        let mut text = match (outcome, name, error) {
            (RequestAttemptOutcome::Done, Some(name), _) => format!(
                "Operator request {uri} is done: the operator accepted it, and the bucket {name}{} now exists.",
                home.map(|home| format!(" of thread {home}")).unwrap_or_default()
            ),
            (_, _, Some(error)) => format!(
                "Operator request {uri} {}; no bucket was created. Reason: {error}",
                outcome_phrase(outcome)
            ),
            _ => format!("Operator request {uri} {}.", outcome_phrase(outcome)),
        };
        if request.state == RequestState::Open {
            text.push_str("\nThe request reopened: the bucket is created only if the operator accepts it again.");
        }
        return text;
    }
    if request.kind == RequestKind::SecretSlot {
        if let Some(presence) = evidence.cloned().and_then(|evidence| {
            serde_json::from_value::<cairn_common::secret_slot::SecretSlotPresence>(evidence).ok()
        }) {
            return super::secret_slot::render_presence(&presence);
        }
    }
    let fenced = (request.kind == RequestKind::FencedCommand)
        .then(|| {
            evidence
                .cloned()
                .map(serde_json::from_value::<FencedCommandReport>)
        })
        .flatten()
        .and_then(Result::ok);
    let has_fenced_report = fenced.is_some();
    let mut text = match (fenced, evidence) {
        (Some(fenced), _) => {
            render_fenced_command(uri, &fenced, outcome, FencedCommandOutput::Window)
        }
        (None, Some(evidence)) => format!(
            "Operator request {uri} {}. Its report:\n```json\n{}\n```",
            outcome_phrase(outcome),
            serde_json::to_string_pretty(evidence).unwrap_or_else(|_| evidence.to_string())
        ),
        (None, None) => {
            let error = report
                .and_then(|report| report.get("error"))
                .and_then(Value::as_str);
            let phase = report
                .and_then(|report| report.get("phase"))
                .and_then(Value::as_str);
            match (error, phase) {
                (Some(error), Some("before_claim" | "before_dispatch")) => format!(
                    "Operator request {uri} failed before it ran; nothing ran. Reason: {error}"
                ),
                (Some(error), _) => format!(
                    "Operator request {uri} {}. Reason: {error}",
                    outcome_phrase(outcome)
                ),
                (None, _) => format!("Operator request {uri} {}.", outcome_phrase(outcome)),
            }
        }
    };
    if *outcome == RequestAttemptOutcome::Inconclusive && !has_fenced_report {
        text.push_str(
            "\nThe attempt is inconclusive: whether the act took effect is unknown, and it is never retried automatically.",
        );
    }
    if request.state == RequestState::Open {
        text.push_str(
            "\nThe request reopened for a fresh acceptance: it runs only if the operator accepts it again.",
        );
    }
    text
}

fn outcome_phrase(outcome: &RequestAttemptOutcome) -> &'static str {
    match outcome {
        RequestAttemptOutcome::Done => "is done",
        RequestAttemptOutcome::Failed => "failed",
        RequestAttemptOutcome::RolledBack => "was rolled back",
        RequestAttemptOutcome::Cancelled => "was cancelled",
        RequestAttemptOutcome::Inconclusive => "is inconclusive",
    }
}

const OUTPUT_WINDOW_BYTES: usize = cairn_common::delivery::SMALLEST_DECLARED_DELIVERY_BYTES;

const REFUSED_OUTPUT_WINDOW_BYTES: usize = 4 * 1024;

#[derive(Clone, Copy)]
pub enum FencedCommandOutput<'a> {
    Window,
    Whole {
        // WHY: The member read can page the first run separately; the waiting reply must carry its own bounded output.
        refusal_reference: Option<&'a str>,
    },
}

pub const STORED_OUTPUT_OMISSION_NOTICE: &str =
    "[the request kept this output's head and tail; the middle was too large to keep]";

pub fn render_fenced_command(
    uri: &str,
    report: &FencedCommandReport,
    outcome: &RequestAttemptOutcome,
    output_view: FencedCommandOutput<'_>,
) -> String {
    let stopped_by_cairn = report.stopped.as_ref().filter(|stop| stop.is_cairns_own());
    let headline = if !report.ran && *outcome == RequestAttemptOutcome::Inconclusive {
        "whether the command ran is unknown".to_string()
    } else if !report.ran {
        "the act did not run".to_string()
    } else if let Some(stop) = stopped_by_cairn {
        let at = report
            .teardown
            .as_ref()
            .map(|teardown| format!(" at {}", utc_clock(teardown.at_unix_ms)))
            .unwrap_or_default();
        let after = report
            .duration_ms
            .map(|ms| format!(" after {}", duration(ms)))
            .unwrap_or_default();
        match stop {
            CommandStop::ExecutorStopping { reason } => format!(
                "the act ran and Cairn stopped the command{at}{after}, because its executor was stopping ({reason})"
            ),
            other => format!(
                "the act ran and Cairn stopped the command{at}{after}: {}",
                other.describe()
            ),
        }
    } else if report.end_is_unknown() {
        let at = report
            .started_at_ms
            .map(|ms| format!(" at {}", utc_clock(ms)))
            .unwrap_or_default();
        format!("the command started{at}, and how it ended is unknown")
    } else if report.timed_out {
        "the act ran and the command timed out".to_string()
    } else {
        match report.exit_code {
            Some(code) => format!("the act ran and the command exited {code}"),
            None => "the act ran and the command reported no exit code".to_string(),
        }
    };
    let mut lines = vec![format!("Operator request {uri}: {headline}.")];
    if *outcome == RequestAttemptOutcome::Inconclusive {
        lines.push(if report.ran {
            "Whether the command took effect is unknown. It is never retried automatically.".into()
        } else {
            "It is never retried automatically.".into()
        });
    }
    if let Some(ms) = report.duration_ms {
        lines.push(format!("Duration: {}", duration(ms)));
    }
    if let Some(teardown) = &report.teardown {
        lines.push(format!("Stopped with: {}", teardown.describe()));
    }
    if let Some(executor) = &report.executor {
        lines.push(format!(
            "Executor: {} (build {}, connection generation {})",
            executor.name, executor.executor_build_id, executor.connection_generation
        ));
    }
    if let Some(environment) = &report.environment {
        let passed = if environment.names.is_empty() {
            String::new()
        } else {
            format!("; passed {}", environment.names.join(", "))
        };
        let confinement = super::fenced_command::confinement_phrase(report.sandbox);
        lines.push(format!(
            "Ran in: bash, {}{passed}{confinement}",
            environment.source
        ));
    }
    if let Some(first) = &report.sandbox_refusal {
        let ended = match (first.timed_out, first.exit_code) {
            (true, _) => "timed out".to_string(),
            (false, Some(code)) => format!("exited {code}"),
            (false, None) => "ended with no exit code".to_string(),
        };
        let after = first
            .duration_ms
            .map(|ms| format!(" after {}", duration(ms)))
            .unwrap_or_default();
        lines.push(format!(
            "Ran twice. The first attempt, under the credential floor, {ended} with `{}`{after}; Cairn ran the whole command again from the start with no sandbox, so anything before that point ran twice. The result below is the second run.",
            first.refusal.line
        ));
        lines.extend(first.sandbox_denials.iter().map(|denial| denial.describe()));
        let output = match output_view {
            FencedCommandOutput::Window => first.output.trim_end_matches('\n'),
            FencedCommandOutput::Whole { .. } => &first.output,
        };
        if !output.is_empty() {
            if let FencedCommandOutput::Whole {
                refusal_reference: Some(reference),
            } = output_view
            {
                lines.push(format!("First attempt's output: {reference}"));
            } else {
                let shown = match output_view {
                    FencedCommandOutput::Window => {
                        cairn_common::read::elide_tail_biased(output, REFUSED_OUTPUT_WINDOW_BYTES)
                    }
                    FencedCommandOutput::Whole { .. } => output.to_string(),
                };
                let fence = fence_for(&shown);
                let separator = if shown.ends_with('\n') { "" } else { "\n" };
                lines.push(format!(
                    "First attempt's output:\n{fence}text\n{shown}{separator}{fence}"
                ));
                if matches!(output_view, FencedCommandOutput::Whole { .. })
                    && first
                        .output_bytes
                        .is_some_and(|bytes| bytes as usize > first.output.len())
                {
                    lines.push(STORED_OUTPUT_OMISSION_NOTICE.to_string());
                }
            }
        }
    }
    if let Some(detail) = report.detail.as_deref().filter(|detail| !detail.is_empty()) {
        lines.push(format!("Detail: {detail}"));
    }
    lines.extend(report.checkout_notes.iter().map(|note| note.text.clone()));
    if report
        .not_run_reason
        .is_some_and(|reason| reason.waits_on_the_agent())
    {
        lines.push("Nothing ran. Clear what is listed above before filing again. A new filing requires fresh approval.".into());
    }
    lines.extend(
        report
            .sandbox_denials
            .iter()
            .map(|denial| denial.describe()),
    );
    let output = match output_view {
        FencedCommandOutput::Window => report.output.trim_end_matches('\n'),
        FencedCommandOutput::Whole { .. } => &report.output,
    };
    if !output.is_empty() {
        let shown = match output_view {
            FencedCommandOutput::Window => {
                cairn_common::read::elide_tail_biased(output, OUTPUT_WINDOW_BYTES)
            }
            FencedCommandOutput::Whole { .. } => output.to_string(),
        };
        let fence = fence_for(&shown);
        let separator = if shown.ends_with('\n') { "" } else { "\n" };
        lines.push(format!(
            "Output (stdout, then stderr after its `stderr:` line, as `run` shows it):\n{fence}text\n{shown}{separator}{fence}"
        ));
        if shown.len() != output.len() {
            let kept = output
                .bytes()
                .zip(shown.bytes())
                .take_while(|(left, right)| left == right)
                .filter(|(byte, _)| *byte == b'\n')
                .count();
            lines.push(format!(
                "[the middle of the output is omitted above; continue: {uri}?section=output&offset={kept}]"
            ));
        }
        if report
            .output_bytes
            .is_some_and(|bytes| bytes as usize > report.output.len())
        {
            lines.push(STORED_OUTPUT_OMISSION_NOTICE.to_string());
        }
    } else if report.end_is_unknown() {
        lines.push("None of the command's output was recovered.".to_string());
    } else if report.ran {
        lines.push("The command printed no output.".to_string());
    }
    lines.join("\n")
}

fn utc_clock(unix_ms: u64) -> String {
    let seconds = (unix_ms / 1_000) % 86_400;
    format!(
        "{:02}:{:02}:{:02}Z",
        seconds / 3_600,
        seconds / 60 % 60,
        seconds % 60
    )
}

fn duration(ms: u64) -> String {
    if ms < 1_000 {
        format!("{ms} ms")
    } else {
        format!("{:.1} s", ms as f64 / 1_000.0)
    }
}

fn fence_for(text: &str) -> String {
    let longest = text.split(|c| c != '`').map(str::len).max().unwrap_or(0);
    "`".repeat(longest.max(2) + 1)
}

#[cfg(any(test, feature = "test-utils"))]
#[cfg_attr(not(test), allow(dead_code))]
pub mod testing {
    use super::*;
    use cairn_common::requests::RequestAttempt;
    use serde_json::json;

    pub fn request(kind: RequestKind, state: RequestState) -> OperatorRequest {
        serde_json::from_value(json!({
            "id": "r1", "uri": "cairn://requests/r1", "workspace_id": "default",
            "cohort_id": "c1", "member_request_ids": ["r1"], "kind": kind,
            "target": null, "target_identity": "machine", "coalescing_key": null,
            "revision": 1, "state": state, "created_at": 1, "updated_at": 1,
            "current_attempt": null, "fulfilled_by_attempt": null, "report": null,
            "requesters": [], "facts": null, "attempts": [], "available": true,
            "unavailable_reason": null, "verification_floor": kind.verification_floor()
        }))
        .unwrap()
    }

    pub fn with_attempt(
        mut request: OperatorRequest,
        id: &str,
        outcome: RequestAttemptOutcome,
        report: Value,
    ) -> OperatorRequest {
        let attempt: RequestAttempt = RequestAttempt {
            id: id.into(),
            authorization_event_id: format!("event-{id}"),
            acceptance: acceptance(),
            state: if outcome == RequestAttemptOutcome::Done {
                RequestState::Done
            } else {
                RequestState::Failed
            },
            claim_id: Some("claim".into()),
            outcome: Some(outcome),
            report: Some(report.clone()),
            updated_at: 2,
        };
        request.report = Some(report);
        request.attempts.push(attempt);
        request
    }

    fn acceptance() -> cairn_common::requests::RequestAcceptance {
        use cairn_common::identity::*;
        let principal = PrincipalRef::Machine {
            device_id: "test-device".into(),
        };
        let verification = VerificationRecord::new(
            VerificationMethod::DesktopCredential,
            VerificationStatus::Verified,
            None,
            None,
            None,
            Some(CredentialRef::new("desktop_operator_credential").unwrap()),
            VerificationStrength::new("local_shared_secret").unwrap(),
            1,
            Vec::new(),
        )
        .unwrap();
        let evidence = AppearanceEvidence::new(
            AppearanceTransport::AuthenticatedDesktop,
            Address::Desktop {
                device_id: "test-device".into(),
            },
            verification,
            1,
            None,
        )
        .unwrap();
        cairn_common::requests::RequestAcceptance {
            upstream_contribution: None,
            upstream_contribution_open: None,
            schema_version: 1,
            install_id: "install".into(),
            workspace_id: "default".into(),
            cohort_id: "c1".into(),
            request_ids: vec!["r1".into()],
            attempt_id: "a1".into(),
            actor_id: "actor".into(),
            kind: RequestKind::FencedCommand,
            target: None,
            target_identity: "machine".into(),
            binding: cairn_common::authorization::ActBinding::fresh(
                &super::super::registry::act_digest(
                    RequestKind::FencedCommand,
                    None,
                    None,
                    None,
                    None,
                ),
            ),
            facts_version: 1,
            shown_facts_version: None,
            rebound: vec![],
            revision: 1,
            candidate_commit: None,
            base_commit: None,
            policy_project_id: None,
            drain: None,
            fenced_command: None,
            chained_from: None,
            carried_from: None,
            secret_slot: None,
            operator: principal.clone(),
            appearance: AppearanceSnapshot::new(principal, evidence, vec![], None).unwrap(),
            accepted_at: 1,
        }
    }

    pub fn test_request_with_report(target: String, report: Value) -> OperatorRequest {
        let mut request = with_attempt(
            request(RequestKind::FencedCommand, RequestState::Done),
            "a1",
            RequestAttemptOutcome::Done,
            report,
        );
        request.target = Some(target);
        request
    }
}

#[cfg(test)]
mod tests {
    pub use super::testing::*;
    use super::*;
    use cairn_common::requests::FencedCommandExecutorReport;
    use serde_json::json;

    fn fenced(ran: bool, exit_code: Option<i32>, output: &str) -> Value {
        json!({"evidence": FencedCommandReport {
            ran,
            not_run_reason: None,
            exit_code,
            timed_out: false,
            duration_ms: Some(2_500),
            output: output.into(),
            output_bytes: Some(output.len() as u64),
            environment: None,
            sandbox: None,
            executor: Some(FencedCommandExecutorReport {
                executor_id: "exec-id".into(),
                device_id: "device".into(),
                name: "bbs".into(),
                executor_build_id: "build-7".into(),
                connection_generation: 3,
                hostname: None,
            }),
            cell_request_id: "cell".into(),
            cell_attempt_id: "cell-attempt".into(),
            detail: Some("scratch written back".into()),
            landed_commit: None,
            sealed_commit: None,
            base: None,
            sandbox_refusal: None,
            sandbox_denials: Vec::new(),
            stopped: None,
            teardown: None,
            started_at_ms: None,
            checkout_notes: Vec::new(),
        }, "builtCommit": null})
    }

    #[test]
    fn a_rerun_reports_both_attempts_and_that_the_command_ran_twice() {
        let mut report = fenced(true, Some(0), "Filtering the log data\n2026-12-05 entry");
        report["evidence"]["environment"] =
            json!({"source":"login shell /bin/zsh","names":["PATH"]});
        report["evidence"]["sandbox"] = json!("operatorUnsandboxed");
        report["evidence"]["sandboxRefusal"] = json!({
            "sandbox": "credentialFloor", "exitCode": 64, "timedOut": false,
            "refusal": {"signature": "cannotRunWhileSandboxed", "line": "log: Cannot run while sandboxed"},
            "durationMs": 400, "output": "log: Cannot run while sandboxed\n", "outputBytes": 32,
            "cellAttemptId": "cell-attempt"
        });
        let done = with_attempt(
            request(RequestKind::FencedCommand, RequestState::Done),
            "a1",
            RequestAttemptOutcome::Done,
            report,
        );
        let text = render_outcome(&done);
        for said in [
            "the act ran and the command exited 0.",
            "Ran in: bash, login shell /bin/zsh; passed PATH, with no sandbox",
            "Ran twice. The first attempt, under the credential floor, exited 64 with `log: Cannot run while sandboxed` after 400 ms; Cairn ran the whole command again from the start with no sandbox, so anything before that point ran twice.",
            "First attempt's output:\n```text\nlog: Cannot run while sandboxed\n```",
        ] {
            assert!(text.contains(said), "{said}\n---\n{text}");
        }
        let first = text.find("First attempt's output").unwrap();
        let second = text.find("Filtering the log data").unwrap();
        assert!(first < second, "{text}");

        let mut floored = fenced(true, Some(2), "failed");
        floored["evidence"]["environment"] = json!({"source":"login shell /bin/zsh","names":[]});
        floored["evidence"]["sandbox"] = json!("credentialFloor");
        let text = render_outcome(&with_attempt(
            request(RequestKind::FencedCommand, RequestState::Done),
            "a1",
            RequestAttemptOutcome::Done,
            floored,
        ));
        assert!(
            text.contains("Ran in: bash, login shell /bin/zsh, under the credential floor"),
            "{text}"
        );
        assert!(!text.contains("Ran twice"), "{text}");
    }

    #[test]
    fn a_non_zero_exit_is_an_act_that_ran_and_output_cannot_close_its_fence() {
        let failed = with_attempt(
            request(RequestKind::FencedCommand, RequestState::Done),
            "a1",
            RequestAttemptOutcome::Done,
            fenced(true, Some(101), "```\nerror[E0425]"),
        );
        let text = render_outcome(&failed);
        assert!(
            text.contains("the act ran and the command exited 101."),
            "{text}"
        );
        assert!(text.contains("````text\n```\nerror[E0425]\n````"), "{text}");
    }

    #[test]
    fn a_ran_report_returns_exit_status_output_and_environment() {
        let mut report = fenced(true, Some(0), "Logged in\n\nstderr:\nwarn");
        report["evidence"]["environment"] =
            json!({"source":"login shell /bin/zsh","names":["GH_HOST","PATH","SHELL"]});
        report["evidence"]["sandboxDenials"] = json!([
            {"denial": {"scope": "path", "path": "/Users/op/.aws/credentials"},
             "operation": "file-read-data", "command": "aws", "streamId": "s:0"},
            {"denial": {"scope": "command"}, "command": "aws", "streamId": "s:0"}
        ]);
        let done = with_attempt(
            request(RequestKind::FencedCommand, RequestState::Done),
            "a1",
            RequestAttemptOutcome::Done,
            report,
        );
        let text = render_outcome(&done);
        assert!(
            text.contains("the act ran and the command exited 0."),
            "{text}"
        );
        assert!(text.contains("Output (stdout, then stderr"), "{text}");
        assert!(text.contains("Logged in\n\nstderr:\nwarn"), "{text}");
        let denied = text
            .find("Sandbox denied: file-read-data on /Users/op/.aws/credentials\nSandbox denied: access (no path recovered)\n")
            .unwrap_or_else(|| panic!("{text}"));
        assert!(denied < text.find("Output (stdout").unwrap(), "{text}");
        assert!(
            text.contains("Ran in: bash, login shell /bin/zsh; passed GH_HOST, PATH, SHELL"),
            "{text}"
        );
        assert!(!text.contains("continue:"), "{text}");
    }

    #[test]
    fn a_failed_cleanup_shows_beside_the_exit_code_and_before_the_output() {
        let mut report = fenced(true, Some(0), "installed");
        report["evidence"]["checkoutNotes"] = json!([
            {"kind": "cleanupFailed", "text": "Checkout cleanup failed: device busy"}
        ]);
        let text = render_outcome(&with_attempt(
            request(RequestKind::FencedCommand, RequestState::Done),
            "a1",
            RequestAttemptOutcome::Done,
            report,
        ));
        let exited = text.find("the command exited 0.").unwrap();
        let note = text
            .find("\nCheckout cleanup failed: device busy\n")
            .unwrap();
        let output = text.find("installed").unwrap();
        assert!(exited < note && note < output, "{text}");
    }

    #[test]
    fn a_large_output_pages_with_a_continue_footer() {
        let output: String = (0..20_000).map(|n| format!("line {n}\n")).collect();
        let large = with_attempt(
            request(RequestKind::FencedCommand, RequestState::Done),
            "a1",
            RequestAttemptOutcome::Done,
            fenced(true, Some(0), &output),
        );
        let text = render_outcome(&large);
        assert!(text.len() < OUTPUT_WINDOW_BYTES + 2_000, "{}", text.len());
        let offset: usize = text
            .split("continue: cairn://requests/r1?section=output&offset=")
            .nth(1)
            .and_then(|rest| rest.split(']').next())
            .and_then(|n| n.parse().ok())
            .unwrap_or_else(|| panic!("no continue footer: {}", &text[text.len() - 300..]));
        let next = output.lines().nth(offset).unwrap();
        assert!(!text.contains(&format!("\n{next}\n")), "{next} was shown");
        assert!(text.contains(&format!("\nline {}\n", offset - 1)));
        assert!(text.contains("line 19999"));
    }

    #[test]
    fn a_timed_out_command_resumes_as_timed_out() {
        let mut report = fenced(true, None, "Command timed out after 1000ms\n\npartial");
        report["evidence"]["timedOut"] = json!(true);
        let timed_out = with_attempt(
            request(RequestKind::FencedCommand, RequestState::Done),
            "a1",
            RequestAttemptOutcome::Done,
            report,
        );
        let text = render_outcome(&timed_out);
        assert!(
            text.contains("the act ran and the command timed out."),
            "{text}"
        );
        assert!(text.contains("partial"), "{text}");
    }

    #[test]
    fn a_pre_effect_failure_returns_its_reason_and_says_the_request_reopened() {
        let reopened = with_attempt(
            request(RequestKind::FencedCommand, RequestState::Open),
            "a1",
            RequestAttemptOutcome::Failed,
            json!({"phase":"before_dispatch","error":"the branch head moved"}),
        );
        let text = render_outcome(&reopened);
        assert!(
            text.contains("failed before it ran; nothing ran. Reason: the branch head moved"),
            "{text}"
        );
    }

    #[test]
    fn an_inconclusive_attempt_says_its_effects_are_unknown_and_not_retried() {
        let lost = with_attempt(
            request(RequestKind::FencedCommand, RequestState::Failed),
            "a1",
            RequestAttemptOutcome::Inconclusive,
            json!({"phase":"dispatch","error":"link lost"}),
        );
        let text = render_outcome(&lost);
        assert!(
            text.contains("is inconclusive. Reason: link lost"),
            "{text}"
        );
    }

    #[test]
    fn only_an_attempt_reported_after_filing_ends_the_wait() {
        let open = request(RequestKind::FencedCommand, RequestState::Open);
        assert!(!reached(&open, None, &[]));
        let reopened = with_attempt(
            open,
            "earlier",
            RequestAttemptOutcome::Failed,
            json!({"phase":"before_claim","error":"executor gone"}),
        );
        assert!(
            !reached(&reopened, None, &["earlier".into()]),
            "a joiner waits past an older failure"
        );
        assert!(
            reached(&reopened, None, &[]),
            "the filer of that attempt is answered by it"
        );
    }

    #[test]
    fn wait_defaults_by_kind_is_stripped_and_a_non_boolean_is_refused_by_name() {
        let filing = |extra: Value| {
            let mut payload = json!({"kind":"rebuild","rationale":"r"});
            payload
                .as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            payload
        };
        assert_eq!(wait_requested(&json!({"kind":"fenced_command"})), Ok(true));
        assert_eq!(wait_requested(&json!({"kind":"rebuild"})), Ok(false));
        assert_eq!(
            wait_requested(&json!({"kind":"fenced_command","wait":false})),
            Ok(false)
        );
        assert_eq!(
            wait_requested(&json!({"kind":"rebuild","wait":true})),
            Ok(true)
        );
        let parsed = split_filing(&filing(json!({"wait":true}))).unwrap();
        assert!(parsed.wait);
        assert_eq!(parsed.input.kind, RequestKind::Rebuild);
        let flat = split_filing(&json!({
            "kind":"fenced_command","command":"gh auth status","rationale":"r","timeout":5_000
        }))
        .unwrap();
        assert!(flat.wait);
        assert!(flat.adjustments.is_empty());
        assert_eq!(
            flat.input.target,
            Some(json!({"command":"gh auth status","timeout":5_000}))
        );
        assert!(split_filing(&filing(json!({"command":"ls"}))).is_err());
        for bad in [json!("yes"), json!(1), json!(null), json!({"until":"done"})] {
            let error = split_filing(&filing(json!({ "wait": bad }))).unwrap_err();
            assert!(error.contains("`wait`"), "{error}");
        }
        assert!(split_filing(&filing(json!({"wait":false,"status":"done"}))).is_err());
    }

    #[test]
    fn the_hand_off_matcher_names_only_a_waiting_requests_append() {
        let call = |payload: Value| json!({"changes":[{"target":"cairn://requests","mode":"append","payload":payload}]});
        assert!(files_a_request(
            "mcp__cairn__write",
            &call(json!({"kind":"fenced_command"}))
        ));
        let mut agy_input = call(json!({"kind":"fenced_command"}));
        agy_input["toolSummary"] = json!("File the request and wait");
        let event = json!({"toolUses":[{
            "id":"agy-request", "name":"mcp__cairn__write", "input":agy_input
        }]})
        .to_string();
        assert_eq!(
            crate::runs::tool_use_correlation::claim_from_events(
                &[event],
                &std::collections::HashSet::new(),
                files_a_request,
            ),
            Claim::One("agy-request".into())
        );
        assert!(!files_a_request(
            "mcp__cairn__write",
            &call(json!({"kind":"fenced_command","wait":false}))
        ));
        assert!(!files_a_request(
            "mcp__cairn__run",
            &call(json!({"kind":"fenced_command"}))
        ));
    }

    async fn seeded() -> Orchestrator {
        let root = tempfile::tempdir().unwrap().keep();
        let local = LocalDb::open_migrated_for_test(root.join("wait.db"))
            .await
            .unwrap();
        local
            .execute_script(
                "INSERT INTO request_cohorts(id,workspace_id,kind,state,created_at,updated_at)
                 VALUES('wait-cohort','default','rebuild','open',1,1);
                 INSERT INTO requests(id,workspace_id,kind,target_identity,cohort_id,state,created_at,updated_at)
                 VALUES('wait-request','default','rebuild','install','wait-cohort','open',1,1);
                 INSERT INTO request_cohort_members(cohort_id,request_id)
                 VALUES('wait-cohort','wait-request');",
            )
            .await
            .unwrap();
        let search = std::sync::Arc::new(
            cairn_core_base::storage::SearchIndex::open_or_create(root.join("search")).unwrap(),
        );
        Orchestrator::builder(
            std::sync::Arc::new(cairn_core_base::db::DbState::new(
                std::sync::Arc::new(local),
                search,
            )),
            std::sync::Arc::new(
                cairn_core_base::services::testing::TestServicesBuilder::new().build(),
            ),
            root,
            crate::surface_testing::surface_ports(),
        )
        .build()
    }

    async fn decline_and_deliver(orch: &Orchestrator) {
        orch.db
            .local
            .execute_script(
                "UPDATE requests SET state='declined',report_json='{\"decision\":\"declined\",\"reason\":\"not on a Friday\"}' WHERE id='wait-request';
                 INSERT INTO request_outbox(id,request_id,kind,payload_json,created_at)
                 VALUES('wait-changed','wait-request','changed','{}',1);",
            )
            .await
            .unwrap();
        super::super::delivery::drain_once(orch).await.unwrap();
    }

    #[tokio::test]
    async fn a_held_call_returns_the_outcome_when_its_change_is_delivered() {
        let orch = seeded().await;
        let held = {
            let orch = orch.clone();
            cairn_common::task::spawn(async move {
                hold_inline(&orch, "wait-request", None, &[], Duration::from_secs(30)).await
            })
        };
        tokio::task::yield_now().await;
        decline_and_deliver(&orch).await;
        let settled = tokio::time::timeout(Duration::from_secs(10), held)
            .await
            .expect("the delivered change wakes the held call")
            .unwrap()
            .unwrap()
            .expect("an outcome inside the budget");
        assert!(render_outcome(&settled).contains("not on a Friday"));
    }

    #[tokio::test]
    async fn inline_wait_reads_only_its_contributions_withdrawal_on_an_open_card() {
        let orch = seeded().await;
        orch.db.local.execute_script(
            "INSERT INTO request_requesters(id,request_id,origin_uri,run_id,principal_json,wake_destination,rationale,requirements_json,normalized_target_json,filing_key,active,created_at,withdrawal_json)
             VALUES
                 ('withdrawn','wait-request','issue-a','run-a','{\"kind\":\"agent\",\"node\":\"cairn://p/cairn/1/1/builder\"}','home-a','a','{}','{}','a',0,1,'{\"withdrawer_uri\":\"cairn://p/cairn/t/t-parent\",\"reason\":\"obsolete\",\"at\":2}'),
                 ('active','wait-request','issue-b','run-b','{\"kind\":\"agent\",\"node\":\"cairn://p/cairn/2/1/builder\"}','home-b','b','{}','{}','b',1,1,NULL);",
        ).await.unwrap();
        let outcome = hold_inline(
            &orch,
            "wait-request",
            Some("withdrawn"),
            &[],
            Duration::from_secs(1),
        )
        .await
        .unwrap()
        .expect("withdrawal answers without settling the card");
        assert_eq!(outcome.state, RequestState::Open);
        let answer = scrubbed_outcome(&outcome, Some("withdrawn"));
        assert!(answer.contains("cairn://p/cairn/t/t-parent"), "{answer}");
        assert!(answer.contains("obsolete"), "{answer}");
        assert!(!reached(&outcome, Some("active"), &[]));
        assert!(
            !reached(&outcome, None, &[]),
            "old parked rows retain card-level behavior"
        );
    }

    #[tokio::test]
    async fn an_already_settled_request_returns_at_once_and_an_open_one_hands_off_at_the_budget() {
        let orch = seeded().await;
        let open = hold_inline(&orch, "wait-request", None, &[], Duration::from_millis(50))
            .await
            .unwrap();
        assert!(open.is_none(), "an open request outlives a short budget");
        decline_and_deliver(&orch).await;
        let settled = tokio::time::timeout(
            Duration::from_secs(1),
            hold_inline(&orch, "wait-request", None, &[], Duration::from_secs(30)),
        )
        .await
        .expect("a settled request needs no signal")
        .unwrap();
        assert_eq!(settled.unwrap().state, RequestState::Declined);
    }
}
