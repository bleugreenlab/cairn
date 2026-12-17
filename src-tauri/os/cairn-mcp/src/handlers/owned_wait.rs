//! The `waitFor` condition vocabulary: duration, terminal exit, terminal output
//! phrase, node check lanes settling. Suspension itself -- the `agent_waits` row, the park, the single
//! synthetic result and single continuation -- belongs to
//! [`cairn_core::internal::runs::durable_suspend`], which this shares with long-running `run` batches.

use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::execution::checks_settlement::{
    node_checks_settlement_for_waiter, resolve_checks_target,
};
use cairn_core::internal::execution::terminal_refs::lookup_terminal_for_wake;
#[cfg(test)]
use cairn_core::internal::execution::terminal_refs::TerminalOwner;
use cairn_core::internal::execution::terminal_refs::{
    project_key_of_home, resolve_terminal_ref, terminal_not_found, TerminalCaller,
};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::runs::batches::open_calls::{OpenInlineWait, SetAside};
use cairn_core::internal::runs::batches::types::{
    ChecksWaitEvent, TerminalWaitEvent, WaitDuration, WaitFor,
};
use cairn_core::internal::runs::durable_suspend::{self, Condition, Record};
use cairn_core::internal::runs::owned_wait::terminal_wait_recovery_note;
pub(crate) use cairn_core::internal::runs::owned_wait::trigger;
use cairn_core::internal::runs::owned_wait::{
    batch_condition, check_requests_condition, job_project_key, own_checks_condition,
};
use cairn_core::internal::runs::tool_use_correlation::{claim_tool_use_id, Claim};
use cairn_core::internal::storage::{LocalDb, RowExt};
use cairn_db::turso::params;
use std::time::Duration;

/// How long a wait stays inline before it arms its durable row.
///
/// The `run` client's verdict for a lost `waitFor` answer depends on this: a
/// callback that failed sooner than this budget cannot have armed anything
/// (`cairn_mcp_server::output::wait_arming`), because a dropped connection
/// aborts this handler with it. Arming earlier would make that verdict wrong.
/// The one wait that arms sooner is one whose turn ended first
/// ([`keep_past_turn_end`]), and no turn reads that call's verdict.
const INLINE_BUDGET: Duration = cairn_common::callback_contract::INLINE_DURABLE_WAIT_BUDGET;
const MAX_MS: u64 = 7 * 24 * 60 * 60 * 1000;

/// What a reissued wait is told when its identical predecessor is still armed
/// for the same turn: the reissue arms nothing, and the turn resumes once.
pub(crate) const WAIT_ALREADY_ARMED: &str = "This wait is already armed for this turn: an identical waitFor recorded earlier is still pending, and its result resumes this turn when it fires. Nothing new was armed.";

/// What the agent reads for a `waitFor` that outlived the inline budget.
///
/// This is the whole agent-visible surface of a durable wait, so it says what
/// actually happened -- the call is continuing -- and never implies anyone
/// declined it. `crate::handlers::suspension_markers` pins that property.
pub(crate) const WAIT_SUSPENDED_MARKER: &str =
    "Wait suspended; the same run call will resume when its condition fires.";

/// The suspension reply: the hand-off marker, and for a terminal that is
/// recovering, when the wait resolves at the latest.
fn suspension_reply(note: Option<&str>) -> String {
    match note {
        Some(note) => format!("{WAIT_SUSPENDED_MARKER} {note}"),
        None => WAIT_SUSPENDED_MARKER.into(),
    }
}

/// What a wait is told when nothing in its turn's transcript is the call it came
/// from. Correlation is the only identity an MCP-hosted agent has, so this is a
/// dead end for the suspension rather than a degraded mode.
const WAIT_CALL_UNRESOLVED: &str = "Could not correlate waitFor with its originating run tool call, so it could not be suspended and nothing is waiting on it now. Reissue it from the active assistant turn if the work still matters.";

/// What a wait is told when several open calls of its turn are indistinguishable
/// from one another. Answering one of them would risk answering another, and a
/// clean refusal is strictly better than a wrong answer.
const WAIT_CALL_AMBIGUOUS: &str = "Could not correlate waitFor with its originating run tool call: this turn has several identical open waits, and nothing distinguishes them, so answering one would risk answering another. This wait could not be suspended; reissue it as the only wait of its turn if the work still matters.";

/// Claim the `run` tool call this wait came from, by finding it in the current
/// turn's transcript.
///
/// This is the identity whenever the request carries no provider tool-use id,
/// not a fallback. The Cairn-native tool loop (`backends::http_loop`) sets its
/// own id, and the MCP shim carries the provider's from `tools/call` `_meta`
/// (`claudecode/toolUseId` or Codex's `callId`); a wait that arrives with
/// neither is bound through this lookup, the sole bridge from its callback back
/// to the provider tool call whose result the resolved wait must complete. Blocking task/question
/// appends correlate the same way.
///
/// The match is semantic: the recorded item's `waitFor` is parsed back into a
/// `WaitFor` and compared as a value. Comparing raw JSON against a re-serialized
/// expectation made identity depend on incidental encoding — an omitted optional,
/// key order, any field added later — under which no terminal exit wait could
/// ever correlate (CAIRN-3115).
///
/// It CLAIMS rather than resolving by recency, because a resolved wait writes a
/// synthetic tool result to whatever id it is handed. Two identical waits in one
/// assistant event both match on contents, and taking the newest would answer one
/// of them with the other's result; the exclusive claim narrows to unanswered,
/// unclaimed invocations and refuses a tie instead (CAIRN-3232).
async fn claim_wait_tool_use_id(
    db: &LocalDb,
    run_id: &str,
    turn_id: &str,
    wait: &WaitFor,
) -> Claim {
    claim_tool_use_id(db, run_id, turn_id, |name, input| {
        if name != "run" && !name.ends_with("__run") {
            return false;
        }
        let Ok((input, _)) = cairn_common::run_grammar::normalize_run_input(input) else {
            return false;
        };
        let Some(commands) = input.get("commands").and_then(|value| value.as_array()) else {
            return false;
        };
        // A wait item is always the sole item in its batch, but it may carry
        // keys of its own (`description`), so identity rests on the parsed wait
        // rather than on the item's key count.
        let [item] = commands.as_slice() else {
            return false;
        };
        item.get("waitFor")
            .and_then(|value| serde_json::from_value::<WaitFor>(value.clone()).ok())
            .is_some_and(|recorded| &recorded == wait)
    })
    .await
}

/// Serve a `waitFor`. A wait with one nearest correct reading is carried out as
/// that reading and the answer says so: a duration outside 1ms..7d waits the
/// nearest bound, and a settled checks wait naming a suite waits on that
/// suite's verdict.
pub async fn handle_owned_wait(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    wait: &WaitFor,
    adjustments: &[cairn_common::adjustment::Adjustment],
) -> String {
    let (served, note) = clamp_wait_duration(wait);
    let mut own: Vec<_> = note.into_iter().collect();
    let answer = serve_owned_wait(orch, request, wait, &served, adjustments, &mut own).await;
    with_wait_adjustments(answer, &own)
}

/// What a `waitFor` a JavaScript cell made came to. None of them is a
/// suspension: nothing is armed, so nothing resumes later.
#[derive(Debug, PartialEq, Eq)]
pub enum InlineChildWait {
    /// The condition fired inside the cell's time: the wait's own answer.
    Fired(String),
    /// Refused before anything was armed or watched.
    Refused(String),
    /// The cell's time ran out first; nothing was armed.
    Expired(String),
}

/// Where an inline wait that cannot finish in its cell sends the agent.
const INLINE_WAIT_ALTERNATIVE: &str = "Wait with a top-level `run` waitFor item instead, which suspends the turn until the condition fires.";

/// Serve `wait` for a JavaScript cell's child call: the same normalization,
/// condition and trigger as [`handle_owned_wait`]'s inline phase, held to the
/// cell's deadline. It never arms an `agent_waits` row, never claims a tool
/// use, and never registers as a steerable call: the cell's own call is the
/// one its turn sees. A duration that cannot end inside the cell's time is
/// refused before anything is watched.
pub async fn handle_inline_child_wait(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    wait: &WaitFor,
    inline: cairn_core::internal::runs::inline_child::InlineChild,
) -> InlineChildWait {
    let (served, note) = clamp_wait_duration(wait);
    let mut own: Vec<_> = note.into_iter().collect();
    let (ctx, db) =
        match cairn_core::internal::callback::run_context::lookup_run_routed(&orch.db, request)
            .await
        {
            Ok(value) => value,
            Err(error) => return InlineChildWait::Refused(error),
        };
    let created = chrono::Utc::now().timestamp_millis();
    let (condition, deadline, adjustment) =
        match normalize(orch, request, &db, &ctx.job_id, &served, created).await {
            Ok(value) => value,
            Err(error) => return InlineChildWait::Refused(error),
        };
    own.extend(adjustment);
    let remaining = inline.remaining();
    if let Some(deadline) = deadline {
        let wanted = u64::try_from(deadline - created).unwrap_or_default();
        if u128::from(wanted) > remaining.as_millis() {
            return InlineChildWait::Refused(format!(
                "A {wanted}ms wait cannot end inside this JavaScript cell, which has {}ms left. {INLINE_WAIT_ALTERNATIVE}",
                remaining.as_millis()
            ));
        }
    }
    let label = condition.label();
    let record = Record {
        id: cairn_common::ids::mint_child(&ctx.run_id),
        job_id: ctx.job_id,
        session_id: durable_suspend::run_session(&db, &ctx.run_id)
            .await
            .ok()
            .flatten()
            .unwrap_or_default(),
        turn_id: orch
            .process_state
            .get_current_turn_id(&ctx.run_id)
            .unwrap_or_default(),
        run_id: ctx.run_id,
        tool_use_id: String::new(),
        condition,
        deadline,
        created,
    };
    match tokio::time::timeout_at(inline.deadline(), trigger(orch.clone(), db, record)).await {
        Ok(Ok(result)) => InlineChildWait::Fired(with_wait_adjustments(result, &own)),
        Ok(Err(error)) => InlineChildWait::Refused(error),
        Err(_) => InlineChildWait::Expired(format!(
            "The wait ({label}) had not fired when this JavaScript cell's time ran out. Nothing was armed, so nothing resumes it. {INLINE_WAIT_ALTERNATIVE}"
        )),
    }
}

/// `answer` carrying the adjustments made to its wait: an `adjusted` field on a
/// JSON answer, `Adjusted:` lines after any other. A suspension hand-off is
/// left whole, because the transcript recognises it only by its exact text;
/// the resumed result carries the adjustments instead.
fn with_wait_adjustments(
    answer: String,
    adjustments: &[cairn_common::adjustment::Adjustment],
) -> String {
    if adjustments.is_empty() || answer.starts_with(WAIT_SUSPENDED_MARKER) {
        return answer;
    }
    let rendered = cairn_common::adjustment::render(adjustments);
    match serde_json::from_str::<serde_json::Value>(&answer) {
        Ok(serde_json::Value::Object(mut fields)) => {
            fields.insert("adjusted".into(), rendered.into());
            serde_json::Value::Object(fields).to_string()
        }
        _ => cairn_common::adjustment::with_summary(answer, adjustments),
    }
}

/// A duration wait's length brought inside 1ms..7d, with the adjustment that
/// names it; any other wait, or a duration that does not parse, unchanged.
fn clamp_wait_duration(wait: &WaitFor) -> (WaitFor, Option<cairn_common::adjustment::Adjustment>) {
    let WaitFor::Duration { duration } = wait else {
        return (wait.clone(), None);
    };
    let ms = match duration {
        WaitDuration::Milliseconds(ms) => *ms,
        WaitDuration::Human(text) => {
            match cairn_core::internal::duration::parse_duration_ms(text) {
                Ok(ms) => ms,
                Err(_) => return (wait.clone(), None),
            }
        }
    };
    let (clamped, bound) = match ms {
        0 => (1, "1ms"),
        ms if ms > MAX_MS => (MAX_MS, "7d"),
        _ => return (wait.clone(), None),
    };
    let received = match duration {
        WaitDuration::Milliseconds(ms) => format!("{ms}ms"),
        WaitDuration::Human(text) => format!("`{text}`"),
    };
    (
        WaitFor::Duration {
            duration: WaitDuration::Milliseconds(clamped),
        },
        Some(cairn_common::adjustment::Adjustment::new(
            "waitFor.duration",
            received,
            bound,
            "a wait lasts from 1ms to 7d",
        )),
    )
}

/// `asked` is the wait as the agent wrote it, which is what its tool call
/// records and so what the call is claimed by; `wait` is the one served.
/// Adjustments made while normalizing land in `own`.
async fn serve_owned_wait(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    asked: &WaitFor,
    wait: &WaitFor,
    adjustments: &[cairn_common::adjustment::Adjustment],
    own: &mut Vec<cairn_common::adjustment::Adjustment>,
) -> String {
    let (ctx, db) =
        match cairn_core::internal::callback::run_context::lookup_run_routed(&orch.db, request)
            .await
        {
            Ok(value) => value,
            Err(error) => return error,
        };
    // The transport's own id when there is one. Otherwise the record stays
    // unbound until the durable path below actually needs a call to answer —
    // see [`bind_call`].
    let tool_use_id = request.tool_use_id.clone().unwrap_or_default();
    let created = chrono::Utc::now().timestamp_millis();
    let (condition, deadline, adjustment) =
        match normalize(orch, request, &db, &ctx.job_id, wait, created).await {
            Ok(value) => value,
            Err(error) => return error,
        };
    own.extend(adjustment);
    let resume_adjustments: Vec<_> = adjustments.iter().chain(own.iter()).cloned().collect();
    // A reissue of a wait whose answer was lost after it armed. Its turn is
    // already yielded (so the process reports no live turn), which is why the
    // turn is the one its active suspension belongs to.
    if let Some(turn_id) = durable_suspend::suspending_turn_id(orch, &db, &ctx.run_id).await {
        let requested_ms = deadline.map(|deadline| deadline - created);
        if already_armed(&db, &ctx.run_id, &turn_id, &condition, requested_ms).await {
            log::info!(
                "refusing a reissued waitFor for run {}: its identical predecessor is still armed",
                ctx.run_id
            );
            return WAIT_ALREADY_ARMED.into();
        }
    }
    let turn_id = match orch.process_state.get_current_turn_id(&ctx.run_id) {
        Some(value) => value,
        None => return "waitFor requires an active turn".into(),
    };
    let session_id = match durable_suspend::run_session(&db, &ctx.run_id).await {
        Ok(Some(value)) => value,
        Ok(None) => return "waitFor requires an active session".into(),
        Err(error) => return error,
    };
    let record = Record {
        id: cairn_common::ids::mint_child(&ctx.run_id),
        job_id: ctx.job_id,
        run_id: ctx.run_id,
        session_id,
        turn_id,
        tool_use_id,
        condition,
        deadline,
        created,
    };

    // A steered message ends the wait inside its inline budget too (tenet
    // 1439), when the call is one its turn issued itself rather than one a
    // script nested in a shell item waits on.
    let steerable = super::run::known_own_call(orch, request).then(|| {
        orch.steerable_calls().open_wait(
            &record.run_id,
            Some(record.tool_use_id.clone()),
            cairn_core::runs::batches::open_calls::InlineWaitKind::WaitFor {
                label: record.condition.label(),
                duration: matches!(record.condition, Condition::Duration),
            },
        )
    });
    let steered = async {
        match &steerable {
            Some(open) => open.steered(orch, request.is_model_facing()).await,
            None => std::future::pending().await,
        }
    };
    #[cfg(test)]
    durable_suspend::test_holds::reach("inline_select", &record.tool_use_id).await;
    // The fast path remains wholly inside the live predecessor turn. Only a
    // budget expiry establishes durable suspension; the slow trigger reuses the
    // absolute deadline or level-triggered terminal state.
    let inline = tokio::select! {
        biased;
        triggered = tokio::time::timeout(
            INLINE_BUDGET,
            trigger(orch.clone(), db.clone(), record.clone()),
        ) => Ok(triggered),
        cause = steered => Err(cause),
    };
    // The registry entry outlives a turn-end set-aside until its row has
    // committed: the end-of-turn settlement and the idle sweep both read its
    // presence as "this call is still being decided", so neither answers it
    // as lost nor tears its process down while the row is being written.
    //
    // A turn-end set-aside already accepted outranks an inline outcome that
    // was ready on the same poll: the select is biased toward the trigger, and
    // its result returned here would go to a socket nobody reads. The outcome
    // is handed to the set-aside wait instead, which reports it by notice.
    let turn_ended = steerable
        .as_ref()
        .and_then(|open| open.set_aside_cause())
        .is_some_and(|cause| matches!(cause, SetAside::TurnEnded));
    let inline = match inline {
        Ok(triggered) if turn_ended => {
            let known = match triggered {
                Ok(Ok(result)) => Some(result),
                Ok(Err(error)) => {
                    Some(serde_json::json!({"outcome":"error","error":error}).to_string())
                }
                Err(_) => None,
            };
            return keep_past_turn_end(
                orch,
                &db,
                record,
                asked,
                resume_adjustments,
                known,
                steerable,
            )
            .await;
        }
        Err(SetAside::TurnEnded) => {
            return keep_past_turn_end(
                orch,
                &db,
                record,
                asked,
                resume_adjustments,
                None,
                steerable,
            )
            .await;
        }
        inline => inline,
    };
    // `None` leaves the inline phase for the durable path: the budget ran
    // out, or a waking notice cut a duration short. Parking is what delivers
    // a notice, so the park ends for it as it lands.
    let inline = match inline {
        Ok(triggered) => triggered.ok(),
        Err(SetAside::Message(message)) => {
            log::info!(
                "waitFor of run {} ended inside its inline budget for message {}",
                record.run_id,
                message.message_id
            );
            return durable_suspend::superseded_by_message_result(&message);
        }
        Err(SetAside::Notice) => {
            log::info!(
                "waitFor duration of run {} parks inside its inline budget for a waking notice",
                record.run_id
            );
            None
        }
        Err(SetAside::TurnEnded) => {
            unreachable!("a turn-end set-aside was handled above")
        }
    };
    drop(steerable);
    match inline {
        Some(Ok(result)) => result,
        Some(Err(error)) => error,
        None => {
            // Durable path. Suspension is established BEFORE the trigger is
            // armed; see `durable_suspend` for why that order is load-bearing.
            // A refusal is already a complete, agent-facing sentence: it says
            // what happened to this wait and what to do next, so it is returned
            // as the call's own result rather than wrapped in another prefix.
            let record = match bind_call(&db, record, asked).await {
                Ok(record) => record,
                Err(refusal) => return refusal,
            };
            let handoff = match durable_suspend::suspend(orch, &db, &record).await {
                Ok(handoff) => handoff,
                Err(error) => return error,
            };
            let note = terminal_wait_recovery_note(&db, &record.job_id, &record.condition).await;
            let watching = durable_suspend::claim_trigger(orch, &record.id);
            let (owned_orch, owned_db, owned_record) = (orch.clone(), db.clone(), record.clone());
            cairn_common::task::spawn(async move {
                let _watching = watching;
                if !handoff.parked().await {
                    log::warn!(
                        "owned wait {} was never parked; leaving it for the orphaned-wait sweep",
                        owned_record.id
                    );
                    return;
                }
                let result =
                    match trigger(owned_orch.clone(), owned_db.clone(), owned_record.clone()).await
                    {
                        Ok(result) => result,
                        Err(error) => {
                            serde_json::json!({"outcome":"error","error":error}).to_string()
                        }
                    };
                let result = cairn_common::adjustment::with_summary(result, &resume_adjustments);
                durable_suspend::drive_resolution(
                    &owned_orch,
                    &owned_db,
                    &owned_record,
                    &result,
                    false,
                )
                .await;
            });
            suspension_reply(note.as_deref())
        }
    }
}

/// Keep a wait whose turn ended inside its inline budget: the provider closed
/// the turn without taking the call's answer, so no reply on this socket
/// reaches the agent. The wait becomes a set-aside durable wait
/// ([`durable_suspend::set_aside`]): there is no turn left to yield, and its
/// result reaches the job as a notice, which starts a turn when the job is at
/// rest. `known` is an outcome the wait already reached as its turn ended; it
/// resolves the row at once instead of the trigger.
///
/// The order is the contract. The call's registry entry (`steerable`) is held
/// until the row has committed or failed, so neither the end-of-turn
/// settlement nor the idle sweep acts on a call still being decided. It is
/// then released and the call's transcript answer persisted
/// ([`cairn_core::internal::orchestrator::lifecycle::settle_late_set_aside`], a no-op when
/// the end of the turn already answered it), and only then is the resolver
/// armed, so the result can never wake the job before the answer exists. The
/// reply returned here goes to a socket nobody reads.
async fn keep_past_turn_end(
    orch: &Orchestrator,
    db: &std::sync::Arc<LocalDb>,
    record: Record,
    asked: &WaitFor,
    resume_adjustments: Vec<cairn_common::adjustment::Adjustment>,
    known: Option<String>,
    steerable: Option<OpenInlineWait>,
) -> String {
    let (run_id, turn_id) = (record.run_id.clone(), record.turn_id.clone());
    let kept = match bind_call(db, record.clone(), asked).await {
        Ok(record) => durable_suspend::set_aside(orch, db, &record)
            .await
            .map(|()| record),
        Err(refusal) => Err(refusal),
    };
    drop(steerable);
    cairn_core::internal::orchestrator::lifecycle::settle_late_set_aside(
        orch, &run_id, &turn_id, None,
    )
    .await;
    let record = match kept {
        Ok(record) => record,
        Err(error) => {
            log::warn!(
                "turn_end_set_aside_failed: waitFor of run {} ({}) could not be kept after its turn {} ended: {error}",
                record.run_id,
                record.condition.label(),
                record.turn_id
            );
            return error;
        }
    };
    log::info!(
        "waitFor {} of run {} was set aside at its turn's end; its result reaches job {} as a notice",
        record.id,
        record.run_id,
        record.job_id
    );
    let watching = durable_suspend::claim_trigger(orch, &record.id);
    let (owned_orch, owned_db, owned_record) = (orch.clone(), db.clone(), record.clone());
    cairn_common::task::spawn(async move {
        let _watching = watching;
        let result = match known {
            Some(result) => result,
            None => match trigger(owned_orch.clone(), owned_db.clone(), owned_record.clone()).await
            {
                Ok(result) => result,
                Err(error) => serde_json::json!({"outcome":"error","error":error}).to_string(),
            },
        };
        let result = cairn_common::adjustment::with_summary(result, &resume_adjustments);
        durable_suspend::drive_resolution(&owned_orch, &owned_db, &owned_record, &result, false)
            .await;
    });
    durable_suspend::kept_at_turn_end_answer(&record)
}

/// Whether this run's turn already holds an active wait identical to the one
/// arriving: the same condition, and for a duration wait the same requested
/// length. A legitimate sequential re-run never matches, because the first
/// wait's row is resolved once it answers.
async fn already_armed(
    db: &LocalDb,
    run_id: &str,
    turn_id: &str,
    condition: &Condition,
    duration_ms: Option<i64>,
) -> bool {
    let Ok(condition_json) = serde_json::to_string(condition) else {
        return false;
    };
    let is_duration = matches!(condition, Condition::Duration);
    let (run_id, turn_id) = (run_id.to_string(), turn_id.to_string());
    db.read(|c| {
        let (run_id, turn_id, condition_json) =
            (run_id.clone(), turn_id.clone(), condition_json.clone());
        Box::pin(async move {
            let mut rows = c
                .query(
                    "SELECT deadline_ms, created_at FROM agent_waits WHERE run_id=?1 AND predecessor_turn_id=?2 AND condition_json=?3 AND state IN ('pending','resolving')",
                    params![run_id, turn_id, condition_json],
                )
                .await?;
            while let Some(row) = rows.next().await? {
                if !is_duration {
                    return Ok(true);
                }
                let armed_ms = row.opt_i64(0)?.map(|deadline| deadline - row.i64(1).unwrap_or(0));
                if armed_ms == duration_ms {
                    return Ok(true);
                }
            }
            Ok(false)
        })
    })
    .await
    .unwrap_or(false)
}

/// Bind a wait to the provider call it must answer, on the way to suspending it.
///
/// Correlation happens HERE and not at handler entry, because binding a call is
/// only meaningful for a suspension: a wait that finishes inside its inline
/// budget returns its result as the tool call's own return value and never
/// writes a synthetic one. Claiming eagerly would refuse a pair of identical
/// short waits that would both have finished inline perfectly well, and would
/// make every wait pay for a transcript lookup it usually does not need.
async fn bind_call(db: &LocalDb, record: Record, wait: &WaitFor) -> Result<Record, String> {
    if !record.tool_use_id.is_empty() {
        return Ok(record);
    }
    match claim_wait_tool_use_id(db, &record.run_id, &record.turn_id, wait).await {
        Claim::One(tool_use_id) => Ok(Record {
            tool_use_id,
            ..record
        }),
        Claim::None => {
            log::warn!(
                "wait for run {} found no unanswered tool call of its own to suspend on",
                record.run_id
            );
            Err(WAIT_CALL_UNRESOLVED.to_string())
        }
        Claim::Ambiguous(count) => {
            log::warn!(
                "wait for run {} matches {count} indistinguishable open tool calls, so it cannot claim one without risking another call's answer",
                record.run_id
            );
            Err(WAIT_CALL_AMBIGUOUS.to_string())
        }
    }
}

async fn normalize(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    db: &LocalDb,
    caller_job_id: &str,
    wait: &WaitFor,
    now: i64,
) -> Result<
    (
        Condition,
        Option<i64>,
        Option<cairn_common::adjustment::Adjustment>,
    ),
    String,
> {
    match wait {
        WaitFor::Duration { duration } => {
            let ms = parse_duration(duration)?;
            Ok((Condition::Duration, Some(now + ms as i64), None))
        }
        WaitFor::Terminal {
            reference,
            on,
            phrase,
            ..
        } => {
            match on {
                TerminalWaitEvent::Exit if phrase.is_some() => {
                    return Err("terminal exit wait does not accept phrase".into())
                }
                TerminalWaitEvent::Output
                    if phrase.as_deref().map(str::trim).unwrap_or("").is_empty() =>
                {
                    return Err("terminal output wait requires phrase".into())
                }
                _ => {}
            }
            let home = cairn_core::internal::callback::run_context::lookup_home_uri_routed(
                &orch.db, request,
            )
            .await?;
            let project_key = project_key_of_home(&home)?;
            let caller = TerminalCaller {
                job_id: caller_job_id,
                home: &home,
                project_key: &project_key,
            };
            let target = resolve_terminal_ref(db, &caller, reference).await?;
            // Refused now, naming the scope searched, rather than parking a turn
            // on a terminal the poller can never find.
            let present = lookup_terminal_for_wake(db, &target.owner, &target.slug)
                .await
                .map_err(|error| error.to_string())?;
            if present.is_none() {
                return Err(terminal_not_found(db, &caller, &target).await);
            }
            Ok((
                Condition::Terminal {
                    uri: target.uri,
                    slug: target.slug,
                    owner: Some(target.owner),
                    on: on.clone(),
                    phrase: phrase.clone(),
                },
                None,
                None,
            ))
        }
        WaitFor::Checks {
            reference,
            on,
            suite,
            ..
        } => {
            let home = cairn_core::internal::callback::run_context::lookup_home_uri_routed(
                &orch.db, request,
            )
            .await
            .ok();
            if let Some(condition) =
                check_requests_condition(orch, reference, home.as_deref(), suite.as_deref()).await?
            {
                return Ok((condition, None, None));
            }
            let (suite, adjustment) = checks_suite(on, suite.as_deref())?;
            let target = resolve_checks_target(orch, reference, home.as_deref()).await?;
            if target.job_id == caller_job_id {
                return own_checks_condition(orch, target, suite, adjustment).await;
            }
            // Arm-time validation, so a target that can never settle is refused
            // now rather than parking a turn on it. Past this point the poller
            // treats the same errors as transients, because a momentarily
            // unreadable repository says nothing about the lanes.
            let (snapshot, _) = node_checks_settlement_for_waiter(
                orch,
                &target.job_id,
                suite.as_deref(),
                caller_job_id,
            )
            .await?;
            // A dormant node's head can carry review lanes no wave is going to
            // produce (a base advance rebased it and armed nothing). Waiting on
            // it is the moment its verdict matters, so the wait arms the wave.
            cairn_core::internal::execution::checks_settlement::arm_wave_for_waiter(
                orch,
                &target.job_id,
                &snapshot,
            );
            Ok((
                Condition::Checks {
                    uri: target.uri,
                    job_id: target.job_id,
                    suite,
                    own: false,
                },
                None,
                adjustment,
            ))
        }
        WaitFor::Batch { reference, .. } => {
            let home = cairn_core::internal::callback::run_context::lookup_home_uri_routed(
                &orch.db, request,
            )
            .await
            .ok();
            let project = job_project_key(db, caller_job_id)
                .await?
                .ok_or_else(|| "a batch wait needs a caller in a project".to_string())?;
            Ok((
                batch_condition(orch, reference, home.as_deref(), &project).await?,
                None,
                None,
            ))
        }
    }
}

/// The lane set a checks wait watches, from the `on`/`suite` pair, with the
/// adjustment that names any reading of the pair other than as written.
///
/// A settled wait that names a suite can mean only that suite's verdict, so it
/// is carried out as one and the reply says so. A verdict wait that names no
/// suite could mean any lane, so it is refused.
fn checks_suite(
    on: &ChecksWaitEvent,
    suite: Option<&str>,
) -> Result<(Option<String>, Option<cairn_common::adjustment::Adjustment>), String> {
    match (on, suite.map(str::trim).filter(|s| !s.is_empty())) {
        (ChecksWaitEvent::Settled, Some(suite)) => Ok((
            Some(suite.to_string()),
            Some(cairn_common::adjustment::Adjustment::new(
                "waitFor.on",
                format!("`settled` with suite `{suite}`"),
                format!("`verdict` on suite `{suite}`"),
                "a settled wait watches every lane of the node, so a named suite is watched by its verdict",
            )),
        )),
        (ChecksWaitEvent::Verdict, None) => Err("checks verdict wait requires suite, e.g. \
             {kind:\"checks\",ref:\"…/checks\",on:\"verdict\",suite:\"rust-tests\"}"
            .into()),
        (_, suite) => Ok((suite.map(ToString::to_string), None)),
    }
}

fn parse_duration(v: &WaitDuration) -> Result<u64, String> {
    let ms = match v {
        WaitDuration::Milliseconds(v) => *v,
        WaitDuration::Human(v) => cairn_core::internal::duration::parse_duration_ms(v)?,
    };
    if ms == 0 || ms > MAX_MS {
        return Err("duration must be between 1ms and 7d".into());
    }
    Ok(ms)
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_core::internal::db::DbState;
    use cairn_core::internal::execution::checks_settlement::node_checks_settlement;
    use cairn_core::internal::runs::owned_wait::unrequested_checks;
    use cairn_core::internal::services::testing::TestServicesBuilder;
    use cairn_core::internal::storage::SearchIndex;
    use std::sync::Arc;

    async fn test_orchestrator() -> Orchestrator {
        let root = tempfile::tempdir().unwrap().keep();
        let local = LocalDb::open_migrated_for_test(root.join("test.db"))
            .await
            .unwrap();
        for sql in [
            "INSERT INTO workspaces (id,name,created_at,updated_at) VALUES ('w','W',1,1)",
            "INSERT INTO projects (id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES ('p','w','P','prj','/tmp/p',1,1)",
            "INSERT INTO issues (id,project_id,number,title,status,created_at,updated_at) VALUES ('i','p',1,'T','active',1,1)",
            "INSERT INTO executions (id,recipe_id,issue_id,project_id,status,started_at,seq) VALUES ('e','recipe','i','p','running',1,1)",
            "INSERT INTO jobs (id,execution_id,issue_id,project_id,node_name,status,created_at,updated_at,uri_segment) VALUES ('job-1','e','i','p','Builder','running',1,1,'builder')",
            "INSERT INTO runs (id,issue_id,project_id,job_id,status,created_at,updated_at) VALUES ('run-1','i','p','job-1','live',1,1)",
            "INSERT INTO turns (id,session_id,run_id,job_id,sequence,state,created_at,updated_at) VALUES ('old-turn','session-1','run-1','job-1',1,'completed',1,1)",
            "INSERT INTO turns (id,session_id,run_id,job_id,sequence,state,created_at,updated_at) VALUES ('current-turn','session-1','run-1','job-1',2,'active',2,2)",
        ] {
            local.execute(sql, ()).await.unwrap();
        }
        let search = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
        Orchestrator::builder(
            Arc::new(DbState::new(Arc::new(local), search)),
            Arc::new(TestServicesBuilder::new().build()),
            root,
            cairn_core::surface_testing::surface_ports(),
        )
        .build()
    }

    async fn insert_assistant_event(
        db: &LocalDb,
        id: &str,
        run_id: &str,
        turn_id: &str,
        sequence: i64,
        data: serde_json::Value,
    ) {
        let id = id.to_string();
        let run_id = run_id.to_string();
        let turn_id = turn_id.to_string();
        let data = data.to_string();
        db.write(|conn| {
            let (id, run_id, turn_id, data) = (id.clone(), run_id.clone(), turn_id.clone(), data.clone());
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO events(id,run_id,turn_id,sequence,timestamp,event_type,data,created_at) VALUES(?1,?2,?3,?4,1,'assistant',?5,1)",
                    params![id, run_id, turn_id, sequence, data],
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    /// The predicate must accept a run item exactly as the model emits it: with
    /// optional fields omitted rather than sent as null, and with any incidental
    /// key the run schema permits on a wait item (`description`).
    ///
    /// Every fixture here is literal model-shaped JSON, never
    /// `serde_json::to_value(&wait)`. Building the expectation from the same
    /// serializer the predicate uses is what let CAIRN-3115 ship: a serialized
    /// `phrase: null` can never equal an input that omitted the key, so no
    /// terminal exit wait could correlate, while the test asserting otherwise
    /// stayed green.
    #[tokio::test]
    async fn correlates_wait_input_exactly_as_the_model_emits_it() {
        let cases = [
            (
                "terminal exit wait, phrase omitted",
                serde_json::json!({
                    "waitFor":{"kind":"terminal","ref":"cairn:~/terminal/tests","on":"exit"}
                }),
            ),
            (
                "agy duration wait",
                serde_json::json!({"waitFor":{"duration":"3m"}}),
            ),
            (
                "checks settled wait, suite omitted",
                serde_json::json!({
                    "waitFor":{"kind":"checks","ref":"cairn://p/cairn/3427/1/builder/checks","on":"settled"}
                }),
            ),
            (
                "wait item that also carries a description",
                serde_json::json!({
                    "waitFor":{"kind":"terminal","ref":"cairn:~/terminal/tests","on":"exit"},
                    "description":"wait for the suite to finish"
                }),
            ),
        ];
        for (label, item) in cases {
            let orch = test_orchestrator().await;
            // What the handler itself holds: the wait parsed out of that input.
            let wait: WaitFor = serde_json::from_value(item["waitFor"].clone()).unwrap();
            let mut input = serde_json::json!({"commands":[item]});
            if label == "agy duration wait" {
                input["toolSummary"] = serde_json::json!("Wait for the work to finish");
            }
            insert_assistant_event(
                &orch.db.local,
                "event-1",
                "run-1",
                "current-turn",
                1,
                serde_json::json!({"toolUses":[{
                    "toolUseId":"provider-run-id",
                    "name":"mcp__cairn__run",
                    "input":input
                }]}),
            )
            .await;

            assert_eq!(
                claim_wait_tool_use_id(&orch.db.local, "run-1", "current-turn", &wait).await,
                Claim::One("provider-run-id".into()),
                "{label} must correlate with its originating run tool call"
            );
        }
    }

    /// Correlation stays an identity, not a category: a wait item in the current
    /// turn that names a different terminal is not this callback's origin.
    #[tokio::test]
    async fn a_different_wait_in_the_same_turn_does_not_correlate() {
        let orch = test_orchestrator().await;
        insert_assistant_event(
            &orch.db.local,
            "event-1",
            "run-1",
            "current-turn",
            1,
            serde_json::json!({"toolUses":[{
                "toolUseId":"provider-run-id",
                "name":"mcp__cairn__run",
                "input":{"commands":[{"waitFor":{"kind":"terminal","ref":"cairn:~/terminal/tests","on":"exit"}}]}
            }]}),
        )
        .await;
        let other: WaitFor = serde_json::from_value(
            serde_json::json!({"kind":"terminal","ref":"cairn:~/terminal/other","on":"exit"}),
        )
        .unwrap();

        assert_eq!(
            claim_wait_tool_use_id(&orch.db.local, "run-1", "current-turn", &other).await,
            Claim::None
        );
    }

    #[tokio::test]
    async fn identical_prior_turn_wait_is_ignored_until_current_event_arrives() {
        let orch = test_orchestrator().await;
        let wait = WaitFor::Duration {
            duration: WaitDuration::Human("3m".into()),
        };
        let event = |id: &str| {
            serde_json::json!({"toolUses":[{
                "id":id,
                "name":"run",
                "input":{"commands":[{"waitFor":{"duration":"3m"}}]}
            }]})
        };
        insert_assistant_event(
            &orch.db.local,
            "old-event",
            "run-1",
            "old-turn",
            1,
            event("old-provider-id"),
        )
        .await;

        let db = orch.db.local.clone();
        let current_event = event("current-provider-id");
        cairn_common::task::spawn(async move {
            tokio::time::sleep(Duration::from_millis(100)).await;
            insert_assistant_event(
                &db,
                "current-event",
                "run-1",
                "current-turn",
                2,
                current_event,
            )
            .await;
        });

        assert_eq!(
            claim_wait_tool_use_id(&orch.db.local, "run-1", "current-turn", &wait).await,
            Claim::One("current-provider-id".into())
        );
    }

    async fn arm_row(
        db: &LocalDb,
        id: &str,
        turn: &str,
        condition: &Condition,
        deadline: Option<i64>,
    ) {
        let json = serde_json::to_string(condition).unwrap();
        let (id, turn) = (id.to_string(), turn.to_string());
        db.write(|c| {
            let (id, turn, json) = (id.clone(), turn.clone(), json.clone());
            Box::pin(async move {
                c.execute(
                    "INSERT INTO agent_waits(id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,deadline_ms,state,created_at) VALUES(?1,'job-1','run-1','session-1',?2,?1,?3,?4,'pending',1000)",
                    params![id, turn, json, deadline],
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    /// A waitFor whose answer was lost after it armed is reissued in the same
    /// (now parked) turn. The reissue must arm nothing, or the turn would
    /// resume twice; a different wait, or one from an earlier turn, arms.
    #[tokio::test]
    async fn an_identical_wait_reissued_in_its_turn_is_already_armed() {
        let orch = test_orchestrator().await;
        let db = &orch.db.local;
        db.execute(
            "INSERT INTO sessions (id,job_id,status,backend_id,created_at,updated_at) VALUES ('session-1','job-1','open','handle-1',1,1)",
            (),
        )
        .await
        .unwrap();
        let checks = Condition::Checks {
            uri: "cairn://p/prj/2/1/builder/checks".into(),
            job_id: "job-2".into(),
            suite: None,
            own: false,
        };
        arm_row(db, "wait-checks", "current-turn", &checks, None).await;
        arm_row(
            db,
            "wait-3m",
            "current-turn",
            &Condition::Duration,
            Some(1000 + 180_000),
        )
        .await;
        arm_row(
            db,
            "wait-old",
            "old-turn",
            &Condition::Terminal {
                uri: "cairn://p/prj/1/1/builder/terminal/t".into(),
                slug: "t".into(),
                owner: None,
                on: TerminalWaitEvent::Exit,
                phrase: None,
            },
            None,
        )
        .await;

        assert!(already_armed(db, "run-1", "current-turn", &checks, None).await);
        assert!(
            already_armed(
                db,
                "run-1",
                "current-turn",
                &Condition::Duration,
                Some(180_000)
            )
            .await
        );
        // A different duration is a different wait.
        assert!(
            !already_armed(
                db,
                "run-1",
                "current-turn",
                &Condition::Duration,
                Some(240_000)
            )
            .await
        );
        // A different target is a different wait.
        let other = Condition::Checks {
            uri: "cairn://p/prj/3/1/builder/checks".into(),
            job_id: "job-3".into(),
            suite: None,
            own: false,
        };
        assert!(!already_armed(db, "run-1", "current-turn", &other, None).await);
        // A row from an earlier turn does not refuse this turn's wait.
        let old = Condition::Terminal {
            uri: "cairn://p/prj/1/1/builder/terminal/t".into(),
            slug: "t".into(),
            owner: None,
            on: TerminalWaitEvent::Exit,
            phrase: None,
        };
        assert!(!already_armed(db, "run-1", "current-turn", &old, None).await);
        // Once the wait answers, an identical re-run arms normally.
        db.execute(
            "UPDATE agent_waits SET state='resolved' WHERE id='wait-checks'",
            (),
        )
        .await
        .unwrap();
        assert!(!already_armed(db, "run-1", "current-turn", &checks, None).await);
    }

    fn record(condition: Condition, deadline: Option<i64>) -> Record {
        Record {
            id: "wait-1".into(),
            job_id: "job-1".into(),
            run_id: "run-1".into(),
            session_id: "session-1".into(),
            turn_id: "turn-1".into(),
            tool_use_id: "tool-1".into(),
            condition,
            deadline,
            created: chrono::Utc::now().timestamp_millis(),
        }
    }
    #[test]
    fn a_duration_outside_its_bounds_waits_the_nearest_one_and_says_so() {
        let human = |text: &str| WaitFor::Duration {
            duration: WaitDuration::Human(text.into()),
        };
        let (wait, _) = clamp_wait_duration(&human("8d"));
        assert_eq!(
            wait,
            WaitFor::Duration {
                duration: WaitDuration::Milliseconds(MAX_MS)
            }
        );
        let (wait, note) = clamp_wait_duration(&WaitFor::Duration {
            duration: WaitDuration::Milliseconds(0),
        });
        assert_eq!(
            wait,
            WaitFor::Duration {
                duration: WaitDuration::Milliseconds(1)
            }
        );
        assert!(note.is_some());
        assert_eq!(clamp_wait_duration(&human("3m")), (human("3m"), None));
        assert_eq!(clamp_wait_duration(&human("soon")), (human("soon"), None));
        assert_eq!(
            parse_duration(&WaitDuration::Human("3m".into())).unwrap(),
            180000
        );
    }

    #[tokio::test]
    async fn elapsed_duration_returns_without_creating_durable_state() {
        let orch = test_orchestrator().await;
        let now = chrono::Utc::now().timestamp_millis();
        let result = trigger(
            orch.clone(),
            orch.db.local.clone(),
            record(Condition::Duration, Some(now)),
        )
        .await
        .unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&result).unwrap()["outcome"],
            "elapsed"
        );
    }

    #[tokio::test]
    async fn output_wait_fires_on_exit_before_phrase() {
        let orch = test_orchestrator().await;
        orch.db
            .local
            .execute(
                "INSERT INTO job_terminals (id, job_id, session_id, command, status, exit_code, created_at, exited_at, slug, output_tail)
                 VALUES ('t1','job-1','sess-t1','sleep 1','exited',3,1,50,'tests','boom crash exit')",
                (),
            )
            .await
            .unwrap();
        let result = trigger(
            orch.clone(),
            orch.db.local.clone(),
            record(
                Condition::Terminal {
                    uri: "cairn://p/prj/1/1/builder/terminal/tests".into(),
                    slug: "tests".into(),
                    owner: None,
                    on: TerminalWaitEvent::Output,
                    phrase: Some("ready".into()),
                },
                None,
            ),
        )
        .await
        .unwrap();
        let value: serde_json::Value = serde_json::from_str(&result).unwrap();
        assert_eq!(
            value["outcome"], "terminal_exited",
            "an output/phrase wait must resolve when the terminal exits before the phrase"
        );
    }

    #[test]
    fn a_checks_wait_reads_its_on_and_suite_pair_as_one_lane_set() {
        assert_eq!(
            checks_suite(&ChecksWaitEvent::Settled, None).unwrap(),
            (None, None),
            "a settled wait watches every lane"
        );
        assert_eq!(
            checks_suite(&ChecksWaitEvent::Verdict, Some("rust-tests")).unwrap(),
            (Some("rust-tests".to_string()), None)
        );
        let (suite, adjustment) =
            checks_suite(&ChecksWaitEvent::Settled, Some("rust-tests")).unwrap();
        assert_eq!(
            suite.as_deref(),
            Some("rust-tests"),
            "a settled wait naming a suite watches what a verdict wait on it watches"
        );
        let adjustment = adjustment.expect("the reading is reported");
        let answer = with_wait_adjustments(
            serde_json::json!({"outcome":"settled","verdict":"pass"}).to_string(),
            std::slice::from_ref(&adjustment),
        );
        let value: serde_json::Value = serde_json::from_str(&answer).unwrap();
        assert_eq!(
            value["adjusted"],
            "Adjusted: `waitFor.on` `settled` with suite `rust-tests` \u{2192} `verdict` on suite `rust-tests` \
             (a settled wait watches every lane of the node, so a named suite is watched by its verdict)."
        );
        assert_eq!(
            with_wait_adjustments(
                WAIT_SUSPENDED_MARKER.to_string(),
                std::slice::from_ref(&adjustment)
            ),
            WAIT_SUSPENDED_MARKER,
            "a hand-off stays whole; the resumed result carries the adjustment"
        );
        for empty in [None, Some(""), Some("   ")] {
            assert!(
                checks_suite(&ChecksWaitEvent::Verdict, empty)
                    .unwrap_err()
                    .contains("requires suite"),
                "a verdict wait naming no suite watches nothing in particular: {empty:?}"
            );
        }
    }

    #[tokio::test]
    async fn unrequested_lanes_are_scoped_to_durable_head_history_not_review_ids() {
        let orch = test_orchestrator().await;
        let db = &orch.db.local;
        db.execute(
            "INSERT INTO check_requests(id,project_id,suite,subject_job_id,consumer,requester_ref,
                requester_job_id,priority,state,commit_sha,accepted_at_ms,state_since_ms,updated_ms,cadence)
             VALUES('write-attempt','p','migrations','job-1','write','wave','job-1',
                'write_check','failed','head-b',1,1,1,'write')",
            (),
        ).await.unwrap();
        let suites = vec!["migrations".to_string(), "lockfile".to_string()];
        // The write attempt has no observation and no in-memory review id.
        assert_eq!(
            unrequested_checks(db, "job-1", "head-b", &suites)
                .await
                .unwrap(),
            ["lockfile"]
        );
        assert_eq!(
            unrequested_checks(db, "job-1", "head-c", &suites)
                .await
                .unwrap(),
            suites
        );
    }

    /// A child node whose issue has resolved, the way a merge or close leaves
    /// it. Its project's repository path does not exist, so nothing here can
    /// resolve a branch, a worktree, or a contract at a head: whatever the wait
    /// answers, it answers from the database. `lanes` is the plan its last review
    /// wave recorded (`None` for a node that retired before any wave recorded
    /// one), and `answered` the lanes that wrote a verdict for it.
    async fn seed_retired_child(
        orch: &Orchestrator,
        outcome: &str,
        branch: &str,
        lanes: Option<&[&str]>,
        answered: &[&str],
    ) {
        let db = &orch.db.local;
        let issue = format!(
            "INSERT INTO issues (id,project_id,number,title,status,created_at,updated_at) \
             VALUES ('i2','p',2,'Child','{outcome}',1,1)"
        );
        let job = format!(
            "INSERT INTO jobs (id,execution_id,issue_id,project_id,node_name,status,created_at,updated_at,uri_segment,branch) \
             VALUES ('child','e2','i2','p','Builder','running',1,1,'builder','{branch}')"
        );
        for sql in [
            issue.as_str(),
            "INSERT INTO executions (id,recipe_id,issue_id,project_id,status,started_at,seq) VALUES ('e2','recipe','i2','p','running',1,1)",
            job.as_str(),
        ] {
            db.execute(sql, ()).await.unwrap();
        }
        let Some(lanes) = lanes else {
            return;
        };
        let check: cairn_core::config::project_settings::CheckCommand =
            serde_json::from_value(serde_json::json!({"command": "true", "when": "review"}))
                .unwrap();
        let plan = cairn_core::internal::execution::checks_turn_end::WavePlan {
            changed_paths: None,
            base_lint: None,
            capture: None,
            governing_revision: None,
            head: "feedfacecafe0123".to_string(),
            base: "base".to_string(),
            tree_hash: "tree-at-merge".to_string(),
            checks: lanes
                .iter()
                .map(|name| (name.to_string(), check.clone()))
                .collect(),
            applicable_names: lanes.iter().map(|name| name.to_string()).collect(),
            expected_toolchain: String::new(),
            input_hashes: lanes
                .iter()
                .map(|name| (name.to_string(), format!("in-{name}")))
                .collect(),
            unsupported: Default::default(),
        };
        let plan_json = serde_json::to_string(&plan).unwrap();
        db.execute(
            "INSERT INTO turn_end_check_attempts (id,job_id,state,reason,created_at,updated_at,sealed_commit,plan_json) \
             VALUES ('a1','child','failed','the issue resolved',1,1,?1,?2)",
            (plan.head.as_str(), plan_json.as_str()),
        )
        .await
        .unwrap();
        for name in answered {
            let input_hash = format!("in-{name}");
            db.execute(
                "INSERT INTO check_result_cache(project_id,tree_hash,input_hash,check_name,exit_code,passed,output_tail,duration_ms,ran_at,job_id) \
                 VALUES('p','tree-at-merge',?1,?2,0,1,'',1,1,'child')",
                (input_hash.as_str(), *name),
            )
            .await
            .unwrap();
        }
    }

    async fn wait_on_child(orch: &Orchestrator) -> serde_json::Value {
        wait_on_child_suite(orch, None).await
    }

    async fn wait_on_child_suite(orch: &Orchestrator, suite: Option<&str>) -> serde_json::Value {
        let armed = record(
            Condition::Checks {
                uri: "cairn://p/prj/2/1/builder/checks".into(),
                job_id: "child".into(),
                suite: suite.map(str::to_string),
                own: false,
            },
            None,
        );
        let result = tokio::time::timeout(
            Duration::from_secs(30),
            trigger(orch.clone(), orch.db.local.clone(), armed),
        )
        .await
        .expect("a wait on a retired node must resolve, not poll a branch that is gone")
        .expect("a retired node's lanes are readable");
        serde_json::from_str(&result).unwrap()
    }

    /// cairn/5282. The operator merged while the wait was armed, judging on lanes
    /// that had answered. The wait resolves with those verdicts and names the
    /// head they were for, and `/checks` shows the same lanes, rather than the
    /// wait dying as unreadable and the page claiming nothing ever ran.
    #[tokio::test]
    async fn a_wait_on_a_merged_node_resolves_with_the_verdicts_recorded_for_its_last_head() {
        let orch = test_orchestrator().await;
        seed_retired_child(
            &orch,
            "merged",
            "agent/child",
            Some(&["lint", "rust-tests"]),
            &["lint", "rust-tests"],
        )
        .await;

        let value = wait_on_child(&orch).await;
        assert_eq!(value["outcome"], "settled", "{value}");
        assert_eq!(value["retired"]["as"], "merged", "{value}");
        assert_eq!(value["retired"]["head"], "feedfacecafe0123", "{value}");
        assert!(value.get("verdictless").is_none(), "{value}");
        let lanes = value["lanes"].as_array().unwrap();
        assert_eq!(lanes.len(), 2, "{value}");
        assert!(
            lanes.iter().all(|lane| !lane
                .as_str()
                .unwrap()
                .contains("[no verdict recorded at this head]")),
            "{value}"
        );

        let section =
            cairn_core::internal::execution::checks_turn_end::render_turn_end_checks_section(
                &orch,
                "child",
                cairn_core::internal::execution::checks_turn_end::PlacementDetail::Full,
            )
            .await
            .expect("a merged node's /checks is never blank");
        assert!(section.contains("rust-tests"), "{section}");
    }

    /// A merge that lands while a lane still owes its verdict abandons it. The
    /// wait says so in its outcome and lists every lane at its last state.
    #[tokio::test]
    async fn a_wait_on_a_node_merged_mid_wave_resolves_merged_before_settlement() {
        let orch = test_orchestrator().await;
        seed_retired_child(
            &orch,
            "merged",
            "agent/child",
            Some(&["lint", "rust-tests"]),
            &["rust-tests"],
        )
        .await;

        let value = wait_on_child(&orch).await;
        assert_eq!(value["outcome"], "merged_before_settlement", "{value}");
        assert_eq!(value["verdict"], "incomplete", "{value}");
        assert_eq!(value["verdictless"], serde_json::json!(["lint"]), "{value}");
        assert_eq!(value["retired"]["head"], "feedfacecafe0123", "{value}");

        // Cancellation may not yet have marked the attempt terminal.
        orch.db
            .local
            .execute(
                "UPDATE turn_end_check_attempts SET state='submitted' WHERE id='a1'",
                (),
            )
            .await
            .unwrap();
        let value = wait_on_child_suite(&orch, Some("lint")).await;
        assert_eq!(value["verdict"], "incomplete", "{value}");
        assert_eq!(value["outcome"], "merged_before_settlement", "{value}");
        assert!(
            value["lanes"][0]
                .as_str()
                .unwrap()
                .contains("no verdict recorded at this head"),
            "{value}"
        );
        let section =
            cairn_core::internal::execution::checks_turn_end::render_turn_end_checks_section(
                &orch,
                "child",
                cairn_core::internal::execution::checks_turn_end::PlacementDetail::Full,
            )
            .await
            .unwrap();
        assert!(
            section.contains("lint: no verdict recorded at this head"),
            "{section}"
        );

        // A suite the head declared and the wave did not plan has no reading.
        let json = orch
            .db
            .local
            .query_text(
                "SELECT plan_json FROM turn_end_check_attempts WHERE id='a1'",
                (),
            )
            .await
            .unwrap()
            .unwrap();
        let mut plan: cairn_core::internal::execution::checks_turn_end::WavePlan =
            serde_json::from_str(&json).unwrap();
        plan.applicable_names.remove("lint");
        orch.db
            .local
            .execute(
                "UPDATE turn_end_check_attempts SET plan_json=?1 WHERE id='a1'",
                (serde_json::to_string(&plan).unwrap(),),
            )
            .await
            .unwrap();
        let refused = node_checks_settlement(&orch, "child", Some("lint"))
            .await
            .unwrap_err();
        assert!(
            refused.contains("its last review wave did not plan it"),
            "{refused}"
        );
    }

    /// A node that retired before any review wave recorded a plan has no lanes
    /// on record. It still resolves, typed, and never reads as a pass.
    #[tokio::test]
    async fn a_node_closed_before_any_plan_was_recorded_resolves_without_lanes() {
        let orch = test_orchestrator().await;
        seed_retired_child(&orch, "closed", "agent/child", None, &[]).await;

        let value = wait_on_child(&orch).await;
        assert_eq!(value["outcome"], "closed_before_settlement", "{value}");
        assert_eq!(value["verdict"], "incomplete", "{value}");
        assert!(value["retired"]["head"].is_null(), "{value}");

        cairn_core::internal::execution::checks_turn_end::render_turn_end_checks_section(
            &orch,
            "child",
            cairn_core::internal::execution::checks_turn_end::PlacementDetail::Full,
        )
        .await
        .unwrap();
    }

    /// Retirement is not a way around the arming refusal: a node that never had
    /// a branch never had a contract, resolved issue or not.
    #[tokio::test]
    async fn a_node_that_never_had_a_branch_is_still_refused() {
        let orch = test_orchestrator().await;
        seed_retired_child(&orch, "merged", "", None, &[]).await;
        node_checks_settlement(&orch, "child", None)
            .await
            .unwrap_err();
    }

    /// The wait's half of CAIRN-3153. An exit wait reads its answer off the
    /// terminal row, so it carries whatever status finalization recorded — which,
    /// now that an agent terminal's command *is* its lifetime process, is the
    /// command's own exit code rather than a shell's.
    #[tokio::test]
    async fn exit_wait_resolves_with_the_terminals_recorded_status() {
        let orch = test_orchestrator().await;
        orch.db
            .local
            .execute(
                "INSERT INTO job_terminals (id, job_id, session_id, command, status, exit_code, created_at, exited_at, slug, output_tail)
                 VALUES ('t1','job-1','sess-t1','bun test','exited',7,1,50,'tests','1 test failed')",
                (),
            )
            .await
            .unwrap();

        let result = trigger(
            orch.clone(),
            orch.db.local.clone(),
            record(
                Condition::Terminal {
                    uri: "cairn://p/prj/1/1/builder/terminal/tests".into(),
                    slug: "tests".into(),
                    owner: None,
                    on: TerminalWaitEvent::Exit,
                    phrase: None,
                },
                None,
            ),
        )
        .await
        .unwrap();

        let value: serde_json::Value = serde_json::from_str(&result).unwrap();
        assert_eq!(value["outcome"], "exited");
        assert_eq!(
            value["exitCode"], 7,
            "the wait must carry the command's real exit code"
        );
        assert_eq!(value["excerpt"], "1 test failed");
    }

    /// The upgrade window, and the reason an exit wait armed under the old
    /// semantics is not stranded by this change. Startup re-arms every pending
    /// wait, and a terminal orphaned by that same restart is `recovering`: the
    /// wait must not resolve falsely then (nothing has exited), and must resolve
    /// as soon as recovery settles the terminal — whether by re-spawning the
    /// command as its lifetime process and letting it exit, or by proving the
    /// owning executor gone and marking the row exited. The condition is
    /// level-triggered against the row, so it needs nothing the crashed host held.
    #[tokio::test]
    async fn exit_wait_survives_the_recovery_window_then_resolves_when_it_settles() {
        let orch = test_orchestrator().await;
        // A terminal shaped exactly like a pre-upgrade agent command terminal that
        // a host restart orphaned: a command, no operator title, recovering.
        orch.db
            .local
            .execute(
                "INSERT INTO job_terminals (id, job_id, session_id, command, title, status, created_at, slug)
                 VALUES ('t1','job-1','sess-t1','bun test',NULL,'recovering',1,'tests')",
                (),
            )
            .await
            .unwrap();
        let armed = record(
            Condition::Terminal {
                uri: "cairn://p/prj/1/1/builder/terminal/tests".into(),
                slug: "tests".into(),
                owner: None,
                on: TerminalWaitEvent::Exit,
                phrase: None,
            },
            None,
        );

        let premature = tokio::time::timeout(
            Duration::from_millis(300),
            trigger(orch.clone(), orch.db.local.clone(), armed.clone()),
        )
        .await;
        assert!(
            premature.is_err(),
            "a recovering terminal has not exited; the wait must keep waiting"
        );

        orch.db
            .local
            .execute(
                "UPDATE job_terminals SET status='exited', exit_code=7, exited_at=50 WHERE id='t1'",
                (),
            )
            .await
            .unwrap();

        let result = trigger(orch.clone(), orch.db.local.clone(), armed)
            .await
            .unwrap();
        let value: serde_json::Value = serde_json::from_str(&result).unwrap();
        assert_eq!(value["outcome"], "exited");
        assert_eq!(value["exitCode"], 7);
    }

    /// The poller's half of the scope contract. The waiting node owns a running
    /// `dev` and the project owns an exited `dev` that printed its readiness
    /// line: a wait armed on the project terminal answers from the project row,
    /// and one armed on the node's own keeps waiting on its running process.
    #[tokio::test]
    async fn a_project_terminal_wait_polls_the_project_row_not_a_same_slug_node_terminal() {
        let orch = test_orchestrator().await;
        orch.db
            .local
            .execute_script(
                "INSERT INTO job_terminals (id, job_id, session_id, command, status, created_at, slug, output_tail)
                 VALUES ('t-node','job-1','sess-node','bun dev:instance','running',1,'dev','compiling cairn');
                 INSERT INTO job_terminals (id, project_id, session_id, command, status, exit_code, created_at, exited_at, slug, output_tail)
                 VALUES ('t-project','p','sess-project','bun dev:instance','exited',4,1,50,'dev','cairn_lib: app starting
                 then it crashed');",
            )
            .await
            .unwrap();
        let project = |on: TerminalWaitEvent, phrase: Option<&str>| {
            record(
                Condition::Terminal {
                    uri: "cairn://p/prj/terminal/dev".into(),
                    slug: "dev".into(),
                    owner: Some(TerminalOwner::Project {
                        project_id: "p".into(),
                    }),
                    on,
                    phrase: phrase.map(str::to_string),
                },
                None,
            )
        };
        let answer = |result: String| serde_json::from_str::<serde_json::Value>(&result).unwrap();

        let exit = answer(
            trigger(
                orch.clone(),
                orch.db.local.clone(),
                project(TerminalWaitEvent::Exit, None),
            )
            .await
            .unwrap(),
        );
        assert_eq!(exit["outcome"], "exited", "{exit}");
        assert_eq!(exit["exitCode"], 4, "{exit}");
        assert_eq!(exit["terminal"], "cairn://p/prj/terminal/dev", "{exit}");

        let output = answer(
            trigger(
                orch.clone(),
                orch.db.local.clone(),
                project(TerminalWaitEvent::Output, Some("cairn_lib: app starting")),
            )
            .await
            .unwrap(),
        );
        assert_eq!(output["outcome"], "matched", "{output}");

        let node = record(
            Condition::Terminal {
                uri: "cairn://p/prj/1/1/builder/terminal/dev".into(),
                slug: "dev".into(),
                owner: Some(TerminalOwner::Job {
                    job_id: "job-1".into(),
                }),
                on: TerminalWaitEvent::Exit,
                phrase: None,
            },
            None,
        );
        let pending = tokio::time::timeout(
            Duration::from_millis(300),
            trigger(orch.clone(), orch.db.local.clone(), node),
        )
        .await;
        assert!(
            pending.is_err(),
            "the node's own `dev` is still running; the project terminal's exit is not its exit"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_pending_steer_ends_an_inline_terminal_wait_without_stopping_it() {
        use crate::handlers::run::host_batch_testing;
        use cairn_core::internal::runs::durable_suspend::testing::seed_direct;
        let orch = cairn_core::internal::runs::batches::testing::env().await;
        let db = &orch.db.local;
        db.execute(
            "INSERT INTO job_terminals (id,job_id,session_id,command,status,created_at,slug)
             VALUES ('live-terminal','job-1','terminal-session','test','running',1,'probe')",
            (),
        )
        .await
        .unwrap();
        let message = seed_direct(&orch, "steer").await;
        let wait = WaitFor::Terminal {
            kind: cairn_core::internal::runs::batches::types::TerminalWaitKind::Terminal,
            reference: "cairn:~/terminal/probe".into(),
            on: TerminalWaitEvent::Exit,
            phrase: None,
        };
        let request = host_batch_testing::call_request(serde_json::json!({}));
        let reply = tokio::time::timeout(
            Duration::from_secs(5),
            handle_owned_wait(&orch, &request, &wait, &[]),
        )
        .await
        .expect("the inline wait answers before the terminal exits");
        assert_eq!(
            reply,
            durable_suspend::superseded_by_message_result(&message)
        );
        assert_eq!(
            db.query_text(
                "SELECT status FROM job_terminals WHERE id='live-terminal'",
                ()
            )
            .await
            .unwrap()
            .as_deref(),
            Some("running")
        );
        assert_eq!(
            db.query_opt_i64("SELECT COUNT(*) FROM agent_waits", ())
                .await
                .unwrap(),
            Some(0)
        );
    }

    /// A waking notice cuts a duration's inline budget short, whether it was
    /// already pending when the wait opened or arrives while it waits: the
    /// call parks at once rather than after the budget.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_waking_notice_parks_an_inline_duration_at_once() {
        use crate::handlers::run::host_batch_testing;
        use cairn_core::internal::runs::durable_suspend::testing::seed_system_direct;
        let wake = cairn_core::internal::orchestrator::attention_push::Wake::Wake;
        let verdict = "[Check request settled] `rust-lint` on `abc123` — passed.";
        for pending_at_open in [true, false] {
            let orch = cairn_core::internal::runs::batches::testing::env().await;
            if pending_at_open {
                seed_system_direct(&orch, "chk-1", wake, verdict).await;
            }
            let call = cairn_common::task::spawn({
                let orch = orch.clone();
                async move {
                    let wait = WaitFor::Duration {
                        duration: WaitDuration::Human("10m".into()),
                    };
                    let request = host_batch_testing::call_request(serde_json::json!({}));
                    handle_owned_wait(&orch, &request, &wait, &[]).await
                }
            });
            if !pending_at_open {
                for _ in 0..200 {
                    if orch.steerable_calls().has_open("run-1") {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                seed_system_direct(&orch, "chk-1", wake, verdict).await;
                let nudged = tokio::task::spawn_blocking({
                    let orch = orch.clone();
                    move || {
                        cairn_core::messages::delivery::nudge_job_for_urgency(
                            &orch,
                            "job-1",
                            cairn_core::messages::queued::DeliveryUrgency::Queue,
                        )
                    }
                })
                .await
                .unwrap()
                .unwrap();
                assert_eq!(
                    nudged,
                    cairn_core::messages::delivery::NudgeOutcome::QueuedForActiveTurn
                );
            }
            tokio::time::timeout(Duration::from_secs(10), call)
                .await
                .unwrap_or_else(|_| {
                    panic!("pending at open {pending_at_open}: the wait sat out its inline budget")
                })
                .unwrap();
            assert_eq!(
                orch.db
                    .local
                    .query_opt_i64("SELECT COUNT(*) FROM agent_waits WHERE kind='duration'", ())
                    .await
                    .unwrap(),
                Some(1),
                "pending at open {pending_at_open}: the wait parked"
            );
            // The park ends for the notice as it lands.
            let mut answer = None;
            for _ in 0..400 {
                answer = orch
                    .db
                    .local
                    .query_opt_text(
                        "SELECT json_extract(resolution_json,'$.outcome') FROM agent_waits WHERE kind='duration' AND resolution_json IS NOT NULL",
                        (),
                    )
                    .await
                    .unwrap();
                if answer.is_some() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            assert_eq!(
                answer.as_deref(),
                Some("superseded_by_notice"),
                "pending at open {pending_at_open}"
            );
        }
    }

    /// Two duration waits issued in parallel with a notice already pending:
    /// the first opens while its sibling is still unregistered and keeps
    /// waiting, and the second, finding both durations, parks both. The turn
    /// resumes for the notice without sitting out the first's inline budget.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_notice_pending_at_open_parks_every_parallel_duration() {
        use crate::handlers::run::host_batch_testing;
        use cairn_core::internal::runs::durable_suspend::testing::seed_system_direct;
        let orch = cairn_core::internal::runs::batches::testing::env().await;
        let db = orch.db.local.clone();
        let input = serde_json::json!({"commands": [{"waitFor": {"duration": "10m"}}]});
        db.execute(
            "INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,created_at) VALUES('ev-calls','run-1','session-1','pred-turn',1,1,'assistant',?1,1)",
            (serde_json::json!({"eventType": "assistant", "isError": false, "toolUses": [
                {"id": "tool-1", "name": "mcp__cairn__run", "input": input.clone()},
                {"id": "tool-2", "name": "mcp__cairn__run", "input": input.clone()}
            ]})
            .to_string(),),
        )
        .await
        .unwrap();
        seed_system_direct(
            &orch,
            "chk-1",
            cairn_core::internal::orchestrator::attention_push::Wake::Wake,
            "[Check request settled] `rust-lint` on `abc123` — passed.",
        )
        .await;
        let open = |tool_use_id: &'static str| {
            let (orch, input) = (orch.clone(), input.clone());
            cairn_common::task::spawn(async move {
                let wait = WaitFor::Duration {
                    duration: WaitDuration::Human("10m".into()),
                };
                let mut request = host_batch_testing::call_request(input);
                request.tool_use_id = Some(tool_use_id.into());
                handle_owned_wait(&orch, &request, &wait, &[]).await
            })
        };
        let first = open("tool-1");
        for _ in 0..200 {
            if orch.steerable_calls().has_open("run-1") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(!first.is_finished(), "alone, the first keeps waiting");
        let second = open("tool-2");
        for call in [first, second] {
            tokio::time::timeout(Duration::from_secs(10), call)
                .await
                .expect("each duration parks well inside its inline budget")
                .unwrap();
        }
        let mut answers = Vec::new();
        for _ in 0..400 {
            answers = db
                .query_all(
                    "SELECT json_extract(resolution_json,'$.outcome') FROM agent_waits WHERE resolution_json IS NOT NULL",
                    (),
                    |r| r.text(0),
                )
                .await
                .unwrap();
            if answers.len() == 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert_eq!(
            answers,
            vec!["superseded_by_notice", "superseded_by_notice"],
            "the park ends for the notice"
        );
    }

    /// A duration beside another call of the same turn still in flight keeps
    /// its inline phase for a notice: parking would interrupt the turn while
    /// the sibling still owes its answer.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_notice_leaves_an_inline_duration_beside_an_outstanding_sibling() {
        use crate::handlers::run::host_batch_testing;
        use cairn_core::internal::runs::durable_suspend::testing::seed_system_direct;
        let orch = cairn_core::internal::runs::batches::testing::env().await;
        let db = orch.db.local.clone();
        let wait_input = serde_json::json!({"commands": [{"waitFor": {"duration": "10m"}}]});
        let terminal_input = serde_json::json!({"commands": [{"waitFor": {"kind": "terminal", "ref": "cairn:~/terminal/tests", "on": "exit"}}]});
        db.execute(
            "INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,created_at) VALUES('ev-calls','run-1','session-1','pred-turn',1,1,'assistant',?1,1)",
            (serde_json::json!({"eventType": "assistant", "isError": false, "toolUses": [
                {"id": "tool-1", "name": "mcp__cairn__run", "input": wait_input.clone()},
                {"id": "tool-2", "name": "mcp__cairn__run", "input": terminal_input}
            ]})
            .to_string(),),
        )
        .await
        .unwrap();
        seed_system_direct(
            &orch,
            "chk-1",
            cairn_core::internal::orchestrator::attention_push::Wake::Wake,
            "[Check request settled] `rust-lint` on `abc123` — passed.",
        )
        .await;
        let call = cairn_common::task::spawn({
            let orch = orch.clone();
            async move {
                let wait = WaitFor::Duration {
                    duration: WaitDuration::Human("10m".into()),
                };
                let request = host_batch_testing::call_request(wait_input);
                handle_owned_wait(&orch, &request, &wait, &[]).await
            }
        });
        for _ in 0..200 {
            if orch.steerable_calls().has_open("run-1") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let nudged = tokio::task::spawn_blocking({
            let orch = orch.clone();
            move || {
                cairn_core::messages::delivery::nudge_job_for_urgency(
                    &orch,
                    "job-1",
                    cairn_core::messages::queued::DeliveryUrgency::Queue,
                )
            }
        })
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            nudged,
            cairn_core::messages::delivery::NudgeOutcome::QueuedForActiveTurn
        );
        tokio::time::sleep(Duration::from_millis(1_500)).await;
        assert!(!call.is_finished(), "the duration keeps its inline phase");
        assert_eq!(
            db.query_opt_i64("SELECT COUNT(*) FROM agent_waits", ())
                .await
                .unwrap(),
            Some(0),
            "nothing parked"
        );
        call.abort();
    }

    /// A provider can end a turn while its `waitFor` is still inside the
    /// inline budget (Codex did, on a handed-off builder). Through the real
    /// completion entry, with the wait's insert held past the end of turn's
    /// drain: the turn is released without answering the still-deciding call
    /// (nothing false is written), and the idle sweep cannot retire the
    /// process while it decides. Once the row commits, the call is answered
    /// `turn_ended` exactly once, and the wait's result later reaches the job
    /// as a notice, never as an answer into the ended call or a resumed turn.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_wait_open_when_its_turn_ends_is_kept_and_reports_by_notice() {
        use crate::handlers::run::host_batch_testing;
        let orch = cairn_core::internal::runs::batches::testing::env().await;
        let db = orch.db.local.clone();
        let input = serde_json::json!({"commands": [{"waitFor": {"duration": "1s"}}]});
        db.execute(
            "INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,created_at) VALUES('ev-wait','run-1','session-1','pred-turn',1,1,'assistant',?1,1)",
            (serde_json::json!({"eventType": "assistant", "isError": false, "toolUses": [
                {"id": "tool-1", "name": "mcp__cairn__run", "input": input.clone()}
            ]})
            .to_string(),),
        )
        .await
        .unwrap();
        let call = cairn_common::task::spawn({
            let orch = orch.clone();
            async move {
                let wait = WaitFor::Duration {
                    duration: WaitDuration::Human("1s".into()),
                };
                let request = host_batch_testing::call_request(input);
                handle_owned_wait(&orch, &request, &wait, &[]).await
            }
        });
        for _ in 0..200 {
            if orch.steerable_calls().has_open("run-1") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            orch.steerable_calls().has_open("run-1"),
            "the wait is open inline"
        );

        let (entered, release) = durable_suspend::test_holds::hold("set_aside_insert", "tool-1");
        let completed = tokio::task::spawn_blocking({
            let orch = orch.clone();
            move || {
                cairn_core::internal::orchestrator::lifecycle::transition_to_warm_state(
                    &orch, "run-1", None,
                )
            }
        });
        tokio::time::timeout(Duration::from_secs(5), entered)
            .await
            .expect("the turn's end sets the wait aside")
            .unwrap();
        assert!(tokio::time::timeout(Duration::from_secs(15), completed)
            .await
            .expect("the turn is released once its drain ends")
            .unwrap());
        let retired = tokio::task::spawn_blocking({
            let orch = orch.clone();
            move || {
                cairn_core::internal::orchestrator::lifecycle::retire_unowned_idle(
                    &orch,
                    "run-1",
                    cairn_core::internal::orchestrator::lifecycle::RetireGrounds::CliReplaced,
                )
            }
        })
        .await
        .unwrap();
        assert_eq!(
            retired.err(),
            Some(cairn_core::internal::orchestrator::lifecycle::NotRetired::WorkInProcess),
            "a call still being set aside keeps its process"
        );
        assert_eq!(
            db.query_opt_i64(
                "SELECT COUNT(*) FROM events WHERE event_type='tool_result'",
                ()
            )
            .await
            .unwrap(),
            Some(0),
            "nothing answers the call while its row is being written"
        );
        release.send(()).unwrap();
        let reply = tokio::time::timeout(Duration::from_secs(5), call)
            .await
            .expect("the wait answers as soon as it is kept")
            .unwrap();
        assert!(reply.contains("Cairn kept the wait"), "{reply}");
        assert!(!orch.steerable_calls().has_open("run-1"));
        let (hold, tool_use_id) = db
            .query_one("SELECT hold, tool_use_id FROM agent_waits", (), |row| {
                Ok((row.opt_text(0)?, row.text(1)?))
            })
            .await
            .unwrap();
        assert_eq!(
            (hold.as_deref(), tool_use_id.as_str()),
            (Some("set_aside"), "tool-1")
        );

        let answers = || async {
            db.query_all(
                "SELECT json_extract(data,'$.raw.reason'), json_extract(data,'$.toolResult') FROM events WHERE event_type='tool_result'",
                (),
                |row| Ok((row.opt_text(0)?, row.opt_text(1)?)),
            )
            .await
            .unwrap()
        };
        // The handler persists the call's answer before it arms the wait's
        // resolver, so the answer exists before any notice can.
        let answered = answers().await;
        assert_eq!(answered.len(), 1, "{answered:?}");
        assert_eq!(answered[0].0.as_deref(), Some("turn_ended"));
        assert!(
            answered[0]
                .1
                .as_deref()
                .is_some_and(|text| text.contains("Cairn kept the wait")),
            "{answered:?}"
        );

        let notices = || async {
            db.query_all(
                "SELECT content FROM suppressed_wakes WHERE job_id='job-1' AND source_kind=?1",
                (cairn_core::internal::orchestrator::wakes::SOURCE_KIND_DURABLE_WAIT,),
                |row| row.text(0),
            )
            .await
            .unwrap()
        };
        let mut queued = Vec::new();
        for _ in 0..400 {
            queued = notices().await;
            if !queued.is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert_eq!(queued.len(), 1, "the wait's result reaches the job once");
        assert!(queued[0].contains("elapsed"), "{queued:?}");
        assert_eq!(
            answers().await.len(),
            1,
            "nothing answers the ended call again"
        );
        assert_eq!(
            db.query_opt_i64(
                "SELECT COUNT(*) FROM turns WHERE start_reason='wait_resolved'",
                ()
            )
            .await
            .unwrap(),
            Some(0),
            "the ended turn is not resumed"
        );
    }

    /// A wait whose outcome is ready on the very poll its turn's end reaches
    /// it: the set-aside, already accepted, outranks the inline outcome, so the
    /// result is not returned to the unread socket but kept and reported by
    /// notice. The wait is held registered until its deadline has passed and
    /// the turn's end has signalled it, so both outcomes are ready together.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_wait_that_fires_as_its_turn_ends_still_reports_by_notice() {
        use crate::handlers::run::host_batch_testing;
        use cairn_core::internal::runs::batches::open_calls::{
            set_aside_open_calls_for_test as set_aside_open_calls, SetAside,
        };
        let orch = cairn_core::internal::runs::batches::testing::env().await;
        let db = orch.db.local.clone();
        let (entered, release) = durable_suspend::test_holds::hold("inline_select", "tool-1");
        let call = cairn_common::task::spawn({
            let orch = orch.clone();
            async move {
                let wait = WaitFor::Duration {
                    duration: WaitDuration::Milliseconds(1),
                };
                let request = host_batch_testing::call_request(
                    serde_json::json!({"commands": [{"waitFor": {"duration": 1}}]}),
                );
                handle_owned_wait(&orch, &request, &wait, &[]).await
            }
        });
        tokio::time::timeout(Duration::from_secs(5), entered)
            .await
            .expect("the wait opens")
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        set_aside_open_calls(&orch, "run-1", &SetAside::TurnEnded);
        release.send(()).unwrap();

        let reply = tokio::time::timeout(Duration::from_secs(5), call)
            .await
            .expect("the wait answers")
            .unwrap();
        assert!(reply.contains("Cairn kept the wait"), "{reply}");
        assert_eq!(
            db.query_opt_text("SELECT hold FROM agent_waits", ())
                .await
                .unwrap()
                .as_deref(),
            Some("set_aside")
        );
        let mut queued = Vec::new();
        for _ in 0..200 {
            queued = db
                .query_all(
                    "SELECT content FROM suppressed_wakes WHERE job_id='job-1' AND source_kind=?1",
                    (cairn_core::internal::orchestrator::wakes::SOURCE_KIND_DURABLE_WAIT,),
                    |row| row.text(0),
                )
                .await
                .unwrap();
            if !queued.is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert_eq!(queued.len(), 1, "the outcome reaches the job once");
        assert!(queued[0].contains("elapsed"), "{queued:?}");
    }

    #[tokio::test]
    async fn a_parent_waits_on_its_tasks_terminal_for_output_and_exit() {
        let orch = test_orchestrator().await;
        let db = &orch.db.local;
        db.execute_script(
            "INSERT INTO jobs (id,execution_id,issue_id,project_id,parent_job_id,uri_segment,status,created_at,updated_at)
             VALUES ('child','e','i','p','job-1','install-managed','running',1,1);
             INSERT INTO threads (id,project_id,name,created_at,updated_at) VALUES ('thread','p','design',1,1);
             INSERT INTO jobs (id,project_id,thread_id,uri_segment,status,created_at,updated_at)
             VALUES ('thread-job','p','thread','thread','running',1,1);
             INSERT INTO jobs (id,project_id,parent_job_id,uri_segment,status,created_at,updated_at)
             VALUES ('thread-task','p','thread-job','probe','running',1,1);
             INSERT INTO job_terminals (id,job_id,session_id,command,status,created_at,slug,output_tail)
             VALUES ('parent-term','job-1','parent-session','test','exited',1,'install','parent-only');
             INSERT INTO job_terminals (id,job_id,session_id,command,status,created_at,slug,output_tail)
             VALUES ('child-term','child','child-session','test','running',1,'install','child ready');
             INSERT INTO job_terminals (id,job_id,session_id,command,status,created_at,slug,output_tail)
             VALUES ('thread-term','thread-job','thread-session','test','running',1,'install','child ready');
             INSERT INTO job_terminals (id,job_id,session_id,command,status,created_at,slug,output_tail)
             VALUES ('thread-task-term','thread-task','thread-task-session','test','running',1,'install','child ready');",
        ).await.unwrap();

        for uri in [
            "cairn://p/prj/1/1/builder/task/install-managed/terminal/install",
            "cairn://p/prj/design/terminal/install",
            "cairn://p/prj/design/task/probe/terminal/install",
        ] {
            let request = McpCallbackRequest {
                run_id: Some("run-1".into()),
                payload: serde_json::json!({"uri":uri}),
                ..Default::default()
            };
            let read = super::super::resources::handle_read_resource(&orch, &request).await;
            let read: serde_json::Value = serde_json::from_str(&read).unwrap();
            assert_eq!(read["status"], "running", "{read}");
            assert!(
                !read["output"].as_str().unwrap().contains("parent-only"),
                "{read}"
            );

            let mut conditions = Vec::new();
            for (on, phrase) in [
                (TerminalWaitEvent::Output, Some("child ready".to_string())),
                (TerminalWaitEvent::Exit, None),
            ] {
                let wait = WaitFor::Terminal {
                    kind: cairn_core::internal::runs::batches::types::TerminalWaitKind::Terminal,
                    reference: uri.into(),
                    on,
                    phrase,
                };
                let (condition, deadline, _) = normalize(&orch, &request, db, "job-1", &wait, 0)
                    .await
                    .unwrap();
                assert!(deadline.is_none());
                conditions.push(condition);
            }
            let output = trigger(orch.clone(), db.clone(), record(conditions.remove(0), None))
                .await
                .unwrap();
            let output: serde_json::Value = serde_json::from_str(&output).unwrap();
            assert_eq!(output["outcome"], "matched", "{output}");
            assert_eq!(output["terminal"], uri);

            let exit = conditions.remove(0);
            assert!(
                tokio::time::timeout(
                    Duration::from_millis(50),
                    trigger(orch.clone(), db.clone(), record(exit.clone(), None)),
                )
                .await
                .is_err(),
                "the parent's exited same-slug terminal must not satisfy the wait"
            );

            let target =
                cairn_core::internal::execution::terminal_refs::terminal_resource(uri).unwrap();
            let TerminalOwner::Job { job_id } =
                cairn_core::internal::execution::terminal_refs::owner_of(db, &target)
                    .await
                    .unwrap()
            else {
                panic!("expected a job terminal");
            };
            db.execute(
                "UPDATE job_terminals SET status='exited',exit_code=7,exited_at=50 WHERE job_id=?1",
                (job_id.as_str(),),
            )
            .await
            .unwrap();
            let result = trigger(orch.clone(), db.clone(), record(exit, None))
                .await
                .unwrap();
            let result: serde_json::Value = serde_json::from_str(&result).unwrap();
            assert_eq!(result["outcome"], "exited", "{result}");
            assert_eq!(result["exitCode"], 7);
            assert_eq!(result["terminal"], uri);

            let read = super::super::resources::handle_read_resource(&orch, &request).await;
            let read: serde_json::Value = serde_json::from_str(&read).unwrap();
            assert_eq!(read["status"], "exited", "{read}");
            assert_eq!(read["exit_code"], 7, "{read}");
            assert!(
                read["output"].as_str().unwrap().contains("child ready"),
                "{read}"
            );
        }
    }

    #[tokio::test]
    async fn missing_terminal_fails_before_any_durable_wait_exists() {
        let orch = test_orchestrator().await;
        trigger(
            orch.clone(),
            orch.db.local.clone(),
            record(
                Condition::Terminal {
                    uri: "cairn://p/prj/1/1/builder/terminal/missing".into(),
                    slug: "missing".into(),
                    owner: None,
                    on: TerminalWaitEvent::Exit,
                    phrase: None,
                },
                None,
            ),
        )
        .await
        .unwrap_err();
    }

    use cairn_core::internal::runs::batches::detached;

    /// A detached batch of `job`, unsettled, as a call that answered with its
    /// handle leaves it.
    async fn running_batch(orch: &Orchestrator, request_id: &str, job: &str) {
        let batch = detached::DetachedBatch {
            job_id: job.into(),
            run_id: "run-1".into(),
            ..detached::testing::running(request_id)
        };
        detached::insert(&orch.db.local, &batch).await.unwrap();
    }

    fn batch_condition_of(request_id: &str, job: &str) -> Condition {
        Condition::Batch {
            uri: format!("cairn://p/prj/1/1/builder/batches/{request_id}"),
            request_id: request_id.into(),
            job_id: job.into(),
            project: "prj".into(),
        }
    }

    async fn notice_delivered(orch: &Orchestrator, request_id: &str) -> Option<bool> {
        orch.db
            .local
            .query_opt(
                "SELECT delivered_at IS NOT NULL FROM suppressed_wakes WHERE id=?1",
                (cairn_attention::wakes::side_channel::run_batch_notice_id(
                    request_id,
                ),),
                |row| Ok(row.i64(0)? != 0),
            )
            .await
            .unwrap()
    }

    /// A batch that settled before anyone waited answers on the first pass,
    /// with the output its row stores, and the waiter's own result notice is
    /// marked delivered so the result does not arrive a second time.
    #[tokio::test]
    async fn a_batch_wait_on_a_settled_batch_answers_with_its_output_once() {
        let orch = test_orchestrator().await;
        running_batch(&orch, "req-a", "job-1").await;
        assert!(
            detached::settle_and_deliver(
                &orch,
                &orch.db.local,
                "req-a",
                "failed",
                "1 of 1 items failed: item 1 exited 2.\nboom",
            )
            .await
        );
        assert_eq!(notice_delivered(&orch, "req-a").await, Some(false));

        let answer = trigger(
            orch.clone(),
            orch.db.local.clone(),
            record(batch_condition_of("req-a", "job-1"), None),
        )
        .await
        .unwrap();
        assert!(
            answer.starts_with(
                "Batch cairn://p/prj/1/1/builder/batches/req-a settled: failed, committed nothing."
            ),
            "{answer}"
        );
        assert!(answer.ends_with("item 1 exited 2.\nboom"), "{answer}");
        assert_eq!(notice_delivered(&orch, "req-a").await, Some(true));
    }

    /// A parked batch wait is woken by the settlement itself, not by its
    /// heartbeat, so it resumes within moments of the batch settling.
    #[tokio::test]
    async fn a_batch_wait_resumes_when_its_batch_settles() {
        let orch = test_orchestrator().await;
        running_batch(&orch, "req-b", "job-1").await;
        let waiting = cairn_common::task::spawn(trigger(
            orch.clone(),
            orch.db.local.clone(),
            record(batch_condition_of("req-b", "job-1"), None),
        ));
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(!waiting.is_finished(), "a running batch must not answer");
        detached::settle_and_deliver(
            &orch,
            &orch.db.local,
            "req-b",
            detached::SUCCEEDED_VERDICT,
            "ok",
        )
        .await;
        let answer = tokio::time::timeout(Duration::from_secs(2), waiting)
            .await
            .expect("the settlement wakes the wait well before its heartbeat")
            .unwrap()
            .unwrap();
        assert!(answer.contains("settled: succeeded"), "{answer}");
    }

    #[tokio::test]
    async fn a_lost_batch_answers_lost_with_its_evidence() {
        let orch = test_orchestrator().await;
        running_batch(&orch, "req-c", "job-1").await;
        detached::mark_lost(
            &orch,
            &orch.db.local,
            "req-c",
            "its machine's enrolment is gone",
        )
        .await
        .unwrap()
        .unwrap();
        let answer = trigger(
            orch.clone(),
            orch.db.local.clone(),
            record(batch_condition_of("req-c", "job-1"), None),
        )
        .await
        .unwrap();
        assert_eq!(
            answer,
            "Batch cairn://p/prj/1/1/builder/batches/req-c lost: its machine's enrolment is gone. Its outcome is unknown."
        );
    }

    /// A batch another job owns (a sub-agent's) may be waited on, and its
    /// notice stays that job's to read.
    #[tokio::test]
    async fn a_wait_on_another_jobs_batch_leaves_its_notice_queued() {
        let orch = test_orchestrator().await;
        orch.db
            .local
            .execute(
                "INSERT INTO jobs (id,execution_id,issue_id,project_id,node_name,status,created_at,updated_at,uri_segment,parent_job_id) VALUES ('task-1','e','i','p','probe','running',1,1,'probe','job-1')",
                (),
            )
            .await
            .unwrap();
        running_batch(&orch, "req-d", "task-1").await;
        detached::settle_and_deliver(
            &orch,
            &orch.db.local,
            "req-d",
            detached::SUCCEEDED_VERDICT,
            "ok",
        )
        .await;
        let answer = trigger(
            orch.clone(),
            orch.db.local.clone(),
            record(batch_condition_of("req-d", "task-1"), None),
        )
        .await
        .unwrap();
        assert!(answer.contains("settled: succeeded"), "{answer}");
        assert_eq!(notice_delivered(&orch, "req-d").await, Some(false));
    }

    fn batch_wait(reference: &str) -> WaitFor {
        WaitFor::Batch {
            kind: cairn_core::internal::runs::batches::types::BatchWaitKind::Batch,
            reference: reference.into(),
        }
    }

    /// A batch wait arms against a batch it can find, by its node handle, and
    /// refuses one it cannot before anything is armed.
    #[tokio::test]
    async fn a_batch_wait_resolves_its_handle_or_refuses_an_unknown_one() {
        let orch = test_orchestrator().await;
        running_batch(&orch, "req-e", "job-1").await;
        let request = McpCallbackRequest {
            run_id: Some("run-1".into()),
            ..Default::default()
        };
        let (condition, deadline, adjustment) = normalize(
            &orch,
            &request,
            &orch.db.local,
            "job-1",
            &batch_wait("cairn://p/prj/1/1/builder/batches/req-e"),
            0,
        )
        .await
        .unwrap();
        assert!(deadline.is_none() && adjustment.is_none());
        let Condition::Batch {
            request_id, job_id, ..
        } = condition
        else {
            panic!("a batch wait arms a batch condition");
        };
        assert_eq!((request_id.as_str(), job_id.as_str()), ("req-e", "job-1"));

        let Err(refusal) = normalize(
            &orch,
            &request,
            &orch.db.local,
            "job-1",
            &batch_wait("cairn://p/prj/1/1/builder/batches/99"),
            0,
        )
        .await
        else {
            panic!("an unknown batch must be refused");
        };
        assert!(
            refusal.starts_with("No run batch 99 was found"),
            "{refusal}"
        );
        let Err(not_a_batch) = normalize(
            &orch,
            &request,
            &orch.db.local,
            "job-1",
            &batch_wait("cairn://p/prj/1/1/builder/checks"),
            0,
        )
        .await
        else {
            panic!("a non-batch address must be refused");
        };
        assert!(not_a_batch.contains("is not a run batch"), "{not_a_batch}");
    }

    /// An elapsed timer names the batch an event wait would have woken it for,
    /// whether that batch is still running or settled while the timer ran, and
    /// a timer with nothing in flight beside it carries no note. The note comes
    /// from the trigger, so every path that resolves the timer carries it.
    #[tokio::test]
    async fn an_elapsed_timer_names_the_batch_wait_it_could_have_used() {
        let orch = test_orchestrator().await;
        let elapse = || async {
            let now = chrono::Utc::now().timestamp_millis();
            let answer = trigger(
                orch.clone(),
                orch.db.local.clone(),
                record(Condition::Duration, Some(now)),
            )
            .await
            .unwrap();
            serde_json::from_str::<serde_json::Value>(&answer).unwrap()
        };
        let quiet = elapse().await;
        assert_eq!(quiet["outcome"], "elapsed");
        assert!(quiet.get("note").is_none(), "{quiet}");

        running_batch(&orch, "req-f", "job-1").await;
        let beside = elapse().await;
        let note = beside["note"].as_str().expect("a running batch is named");
        assert!(
            note.starts_with("`cairn:~/batches/req-f` is still running: `{waitFor:{kind:\"batch\",ref:\"cairn:~/batches/req-f\"}}`"),
            "{note}"
        );

        // Settled after the next timer started: it ran beside that timer.
        let timer = record(
            Condition::Duration,
            Some(chrono::Utc::now().timestamp_millis()),
        );
        detached::settle_and_deliver(
            &orch,
            &orch.db.local,
            "req-f",
            detached::SUCCEEDED_VERDICT,
            "ok",
        )
        .await;
        let answer = trigger(orch.clone(), orch.db.local.clone(), timer)
            .await
            .unwrap();
        let answer: serde_json::Value = serde_json::from_str(&answer).unwrap();
        assert!(
            answer["note"]
                .as_str()
                .is_some_and(|note| note.contains("settled while this timer ran")),
            "{answer}"
        );
        // A timer that starts after the batch settled has nothing to name.
        assert!(elapse().await.get("note").is_none());

        // A check request open when a timer starts and settled before it fires
        // is named; one filed after the timer started is not.
        let timer = record(
            Condition::Duration,
            Some(chrono::Utc::now().timestamp_millis()),
        );
        let started = timer.created;
        orch.db
            .local
            .execute(
                "INSERT INTO check_requests(id,project_id,accepted_at_ms,suite,consumer,requester_ref,requester_job_id,priority,state,state_since_ms,updated_ms)
                 VALUES('req-early','p',?1,'smoke','requested','test','job-1','review_check','recorded',?2,?2),
                       ('req-late','p',?3,'lint','requested','test','job-1','review_check','queued',?3,?3)",
                (started - 1_000, started + 10, started + 20),
            )
            .await
            .unwrap();
        let answer = trigger(orch.clone(), orch.db.local.clone(), timer)
            .await
            .unwrap();
        let answer: serde_json::Value = serde_json::from_str(&answer).unwrap();
        let note = answer["note"].as_str().unwrap_or_default();
        assert!(
            note.contains("(smoke) settled while this timer ran: `{waitFor:{kind:\"checks\""),
            "{answer}"
        );
        assert!(!note.contains("(lint)"), "{answer}");
    }

    /// A batch wait reads only the caller's own project: a handle under
    /// another project's prefix is refused, and so is a request address under
    /// the caller's prefix whose batch belongs to another project.
    #[tokio::test]
    async fn a_batch_wait_refuses_a_batch_outside_the_callers_project() {
        let orch = test_orchestrator().await;
        for sql in [
            "INSERT INTO projects (id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES ('q','w','Q','oth','/tmp/q',1,1)",
            "INSERT INTO issues (id,project_id,number,title,status,created_at,updated_at) VALUES ('iq','q',1,'T','active',1,1)",
            "INSERT INTO jobs (id,issue_id,project_id,node_name,status,created_at,updated_at,uri_segment) VALUES ('job-q','iq','q','Builder','running',1,1,'builder')",
        ] {
            orch.db.local.execute(sql, ()).await.unwrap();
        }
        running_batch(&orch, "req-q", "job-q").await;
        running_batch(&orch, "req-own", "job-1").await;
        let request = McpCallbackRequest {
            run_id: Some("run-1".into()),
            ..Default::default()
        };
        let arm = |reference: &'static str| {
            let (orch, request) = (orch.clone(), request.clone());
            async move {
                normalize(
                    &orch,
                    &request,
                    &orch.db.local,
                    "job-1",
                    &batch_wait(reference),
                    0,
                )
                .await
                .map(|_| ())
            }
        };
        assert_eq!(arm("cairn://p/prj/requests/req-own").await, Ok(()));
        for (reference, says) in [
            (
                "cairn://p/oth/requests/req-q",
                "names a batch in project `oth`",
            ),
            (
                "cairn://p/oth/requests/req-own",
                "names a batch in project `oth`",
            ),
            (
                "cairn://p/prj/requests/req-q",
                "No run batch req-q was found",
            ),
        ] {
            let refusal = arm(reference).await.unwrap_err();
            assert!(refusal.contains(says), "{reference}: {refusal}");
        }
    }
}
