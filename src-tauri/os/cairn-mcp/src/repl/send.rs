//! The REPL send funnel: the one path every exchange takes into a live
//! interpreter, from an agent's `run` item and from a person's REPL tab alike.
//! Sessions are opened, placed and rendered by `cairn_mcp::repl`; the durable
//! row, transcript and live registry are the engine's (`execution::repl`).

use std::sync::Arc;
use std::time::{Duration, Instant};

use serde::Deserialize;

use cairn_common::executor_protocol::{ResidencyOperation, ResidencyResult};
use cairn_core::internal::callback::repl_lang::ReplLang;
use cairn_core::internal::execution::repl::state::ReplSession;
use cairn_core::internal::execution::repl::store::{self, ReplExitReason};
use cairn_core::internal::execution::repl::{
    emit_exchange_change, emit_repl_change, ReplBinding, ReplExchange, ReplExchangeStatus,
    ReplOrigin,
};
use cairn_core::internal::orchestrator::Orchestrator;

/// Max bytes retained for a single exchange's stdout/stderr capture. Output
/// beyond this is truncated and the exchange is flagged `truncated`.
const OUTPUT_CAP: usize = 64 * 1024;

/// One request's response from the eval-server (the JSON-lines protocol).
#[derive(Debug, Deserialize)]
pub struct ReplResponse {
    /// `"success"` or `"error"`.
    #[serde(rename = "type")]
    pub kind: String,
    /// `repr` of the final expression's value, omitted when the last statement is
    /// not an expression (or evaluates to `None`).
    #[serde(default)]
    pub value: Option<String>,
    /// Message + traceback, present only on `type:error`.
    #[serde(default)]
    pub error: Option<String>,
    #[serde(default)]
    pub stdout: String,
    #[serde(default)]
    pub stderr: String,
    /// Advisory guidance from the eval-server (typescript only; python never sets
    /// it, so serde default keeps it `None`). Currently: a top-level-await send
    /// was auto-wrapped, so its `const`/`let` declarations did not persist.
    #[serde(default)]
    pub note: Option<String>,
    /// Namespace snapshot taken at the end of this evaluation (python only).
    ///
    /// A REPL's namespace can only change as the result of a send, so a snapshot
    /// taken after every eval is not a stale cache — it *is* the live namespace,
    /// always. Piggybacking it on the eval response rather than asking the
    /// interpreter on demand also keeps the read path synchronous and avoids a
    /// real protocol hazard: the response stream is an unkeyed queue, so a
    /// timed-out introspection reply would later be consumed as the next send's
    /// response and desynchronize the session.
    #[serde(default)]
    pub vars: Option<Vec<ReplBinding>>,
}

impl ReplResponse {
    pub fn succeeded(&self) -> bool {
        self.kind == "success"
    }
}

fn now_millis() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

/// Truncate output to [`OUTPUT_CAP`] bytes (on a char boundary), returning the
/// possibly-shortened string and whether it was cut.
fn cap_output(raw: &str) -> (String, bool) {
    if raw.len() <= OUTPUT_CAP {
        return (raw.to_string(), false);
    }
    let mut end = OUTPUT_CAP;
    while end > 0 && !raw.is_char_boundary(end) {
        end -= 1;
    }
    (raw[..end].to_string(), true)
}

fn some_non_empty(value: String) -> Option<String> {
    if value.is_empty() {
        None
    } else {
        Some(value)
    }
}

/// Outcome of one [`send`] round-trip.
enum ReplSendResult {
    /// The eval-server returned a framed response line.
    Response(ReplResponse),
    /// No response within the item timeout; the caller kills the REPL.
    Timeout,
    /// The child had already exited (or its pipes closed) — state is lost.
    Dead,
    /// A framed line that did not parse as the protocol.
    Protocol(String),
}

async fn send(
    orch: &Orchestrator,
    session: &Arc<ReplSession>,
    code: &str,
    timeout: Duration,
) -> ReplSendResult {
    let _guard = session.send_lock.lock().await;
    if !session.is_alive() {
        return ReplSendResult::Dead;
    }
    let mut data = serde_json::json!({"code":code}).to_string().into_bytes();
    data.push(b'\n');
    let result = orch
        .fleet
        .operate_residency(
            orch,
            ResidencyOperation::WriteProcessInput {
                fence: session.fence.clone(),
                process_key: session.process_key.clone(),
                process_generation: session.process_generation,
                data,
            },
        )
        .await;
    if !matches!(result, ResidencyResult::State { .. }) {
        return ReplSendResult::Dead;
    }
    let s = session.clone();
    let recv = tokio::task::spawn_blocking(move || {
        s.responses
            .lock()
            .map_err(|_| ())?
            .recv_timeout(timeout)
            .map_err(|_| ())
    })
    .await;
    match recv {
        Ok(Ok(line)) => serde_json::from_str::<ReplResponse>(&line)
            .map(ReplSendResult::Response)
            .unwrap_or_else(|e| {
                ReplSendResult::Protocol(format!("unparseable eval-server response: {e}: {line}"))
            }),
        _ if session.is_alive() => ReplSendResult::Timeout,
        _ => ReplSendResult::Dead,
    }
}

/// The one hint an agent sees when a slug has no REPL at all. Names `deps`,
/// because the capability existed from the start yet every surface's example
/// omitted it — which is why users fell back to shelling out to `pip install`.
pub fn create_hint(slug: &str) -> String {
    format!(
        "Create it: write cairn:~/repl/{slug} {{interpreter:\"python\", deps:[\"pandas\"]}} \
         (interpreter python | typescript; deps preloads python packages via uv)"
    )
}

/// The one canonical send funnel: record a pending exchange row, run the send,
/// perform any Dead/Timeout kill-and-unregister, settle that same row in place,
/// and announce both writes as `db-change` (plus a `job_repls` change on a
/// session-ending outcome). Both the agent path (`run` item) and the user path
/// (REPL tab composer) route through here so every exchange is recorded and
/// broadcast identically.
///
/// Fails closed (`Err`) on a precondition that predates any exchange — an
/// unknown slug or a language mismatch — so the caller can surface the hint
/// without a phantom transcript card. Once an exchange exists, the outcome is
/// always `Ok(exchange)`; the exchange's `status` carries success/error/died/
/// timeout/protocol.
pub async fn send_recorded(
    orch: &Orchestrator,
    job_id: &str,
    slug: &str,
    code: &str,
    timeout: Duration,
    origin: ReplOrigin,
    expected_lang: Option<ReplLang>,
) -> Result<ReplExchange, String> {
    let session = orch.repl_state.get(job_id, slug).ok_or_else(|| {
        format!(
            "No REPL named '{slug}' is running for this node. {}",
            create_hint(slug)
        )
    })?;
    if let Some(lang) = expected_lang {
        if session.interpreter != lang {
            return Err(format!(
                "REPL '{slug}' is a {} session; this send used interpreter '{}'. Match the REPL's language.",
                session.interpreter.label(),
                lang.label()
            ));
        }
    }

    // Every eval is a newly delivered unit of execution, so it runs against the
    // logical head rather than against whatever the interpreter's checkout held
    // when it spawned. A REPL is another long-lived process in the job's one
    // execution home, and aligning only at spawn left it compiling and importing
    // pre-write source for the rest of its life.
    //
    // Fails closed here, before any exchange row exists, for the same reason the
    // slug and language checks do: a precondition that predates the exchange
    // belongs in the caller's error, not in a phantom transcript card.
    //
    // A branchless session has nothing to align: it lives in the project's live
    // checkout, which is somebody else's working tree at whatever commit they
    // have it on, and moving it would be Cairn editing their tree.
    if let Some((repo_path, branch)) = session.managed_branch.as_ref() {
        let tip =
            cairn_core::internal::fleet::residency::resolve_logical_commit(orch, repo_path, branch)
                .await?;
        cairn_core::internal::fleet::residency::refresh(orch, &session.fence, &tip)
            .await
            .map_err(|error| {
                format!(
                    "REPL '{slug}' was not sent code because its checkout could not be aligned to \
                     the logical head {tip}: {error}"
                )
            })?;
    }

    let seq = session.next_seq();
    let mut exchange = ReplExchange {
        seq,
        generation: session.generation,
        origin,
        code: code.to_string(),
        started_at: now_millis(),
        duration_ms: None,
        status: ReplExchangeStatus::Pending,
        value: None,
        stdout: None,
        stderr: None,
        error: None,
        note: None,
        truncated: false,
    };
    if let Err(error) = store::insert_pending(
        &orch.db.local,
        &session.repl_id,
        session.project_id.as_deref(),
        &exchange,
    )
    .await
    {
        tracing::warn!(%error, slug, "failed to record pending REPL exchange");
    }
    emit_exchange_change(orch);

    let started = Instant::now();
    let result = send(orch, &session, code, timeout).await;
    exchange.duration_ms = Some(started.elapsed().as_millis() as u64);

    let mut session_ended = false;
    let mut exit_reason = None;
    let mut bindings = None;
    match result {
        ReplSendResult::Response(response) => {
            exchange.status = if response.succeeded() {
                ReplExchangeStatus::Success
            } else {
                ReplExchangeStatus::Error
            };
            exchange.value = response.value.and_then(some_non_empty);
            let (stdout, cut_out) = cap_output(response.stdout.trim_end_matches('\n'));
            exchange.stdout = some_non_empty(stdout);
            let (stderr, cut_err) = cap_output(response.stderr.trim_end_matches('\n'));
            exchange.stderr = some_non_empty(stderr);
            exchange.error = response
                .error
                .map(|e| e.trim_end_matches('\n').to_string())
                .and_then(some_non_empty);
            exchange.note = response
                .note
                .map(|n| n.trim().to_string())
                .and_then(some_non_empty);
            exchange.truncated = cut_out || cut_err;
            bindings = response.vars;
        }
        ReplSendResult::Dead => {
            // Read before the stop below, whose own exit would otherwise be
            // reported as the cause of a death it did not cause.
            let reason = session
                .death_reason()
                .map(|reason| format!(" {reason}"))
                .unwrap_or_default();
            // Unregister only if this is still the live session: a close+recreate
            // during the send may have installed a new generation under this slug,
            // which this obsolete outcome must not evict.
            session_ended = orch.repl_state.remove_if(job_id, slug, &session);
            session.stop_and_release(orch).await;
            exit_reason = Some(ReplExitReason::Died);
            exchange.status = ReplExchangeStatus::Died;
            exchange.error = Some(format!(
                "REPL '{slug}' died — its namespace is gone.{reason} The transcript is kept; \
                 create the slug again to resume it with an empty namespace."
            ));
        }
        ReplSendResult::Timeout => {
            // Kill the timed-out child we hold, but unregister only when it is
            // still the registered session, so a replacement generation created
            // during the send is never removed or killed by this stale outcome.
            session_ended = orch.repl_state.remove_if(job_id, slug, &session);
            session.stop_and_release(orch).await;
            exit_reason = Some(ReplExitReason::Timeout);
            exchange.status = ReplExchangeStatus::Timeout;
            exchange.error = Some(format!(
                "REPL '{slug}' send timed out after {}ms; the interpreter was killed and its \
                 namespace lost. The transcript is kept — create the slug again to resume it, \
                 and break long-running work into smaller sends.",
                timeout.as_millis()
            ));
        }
        ReplSendResult::Protocol(message) => {
            session_ended = orch.repl_state.remove_if(job_id, slug, &session);
            session.stop_and_release(orch).await;
            exit_reason = Some(ReplExitReason::Protocol);
            exchange.status = ReplExchangeStatus::Protocol;
            exchange.error = Some(format!(
                "{message}; the namespace is lost. The transcript is kept — create the slug \
                 again to resume it."
            ));
        }
    }

    if let Err(error) = store::settle(&orch.db.local, &session.repl_id, &exchange).await {
        tracing::warn!(%error, slug, "failed to settle REPL exchange");
    }
    // The namespace can only have changed as a result of this send, so the
    // snapshot that rode back on the response IS the live namespace.
    if let Some(vars) = bindings.as_deref() {
        // Generation-fenced: this snapshot describes THIS generation's namespace,
        // and a resume during the settle would otherwise inherit it and report
        // bindings its empty interpreter does not have.
        if let Err(error) =
            store::set_bindings(&orch.db.local, &session.repl_id, session.generation, vars).await
        {
            tracing::warn!(%error, slug, "failed to record REPL bindings");
        }
    }
    emit_exchange_change(orch);
    // Only when this session is still the registered one: a close+recreate during
    // the send installs a new generation on the same row, which this obsolete
    // outcome must not declare dead.
    if session_ended {
        if let Some(reason) = exit_reason {
            // Generation-fenced: `session_ended` proves this session owned the
            // registry slot at removal time, but `stop_and_release` above yields,
            // and a resume can install the next generation in that window. The
            // guard makes this update match zero rows in that case rather than
            // declaring the live replacement dead.
            if let Err(error) =
                store::mark_exited(&orch.db.local, &session.repl_id, session.generation, reason)
                    .await
            {
                tracing::warn!(%error, slug, "failed to mark REPL exited");
            }
        }
        emit_repl_change(orch, "update");
    }
    Ok(exchange)
}

#[cfg(test)]
mod cap_output_tests {
    use super::{cap_output, OUTPUT_CAP};

    #[test]
    fn short_and_exact_output_is_not_truncated() {
        let exact = "a".repeat(OUTPUT_CAP);
        let (out, cut) = cap_output(&exact);
        assert_eq!(out.len(), OUTPUT_CAP);
        assert!(!cut);
    }

    #[test]
    fn truncation_lands_on_a_char_boundary() {
        // A 3-byte char straddling the cap must be dropped whole, not split.
        let mut s = "x".repeat(OUTPUT_CAP - 1);
        s.push('\u{20AC}'); // euro sign occupies OUTPUT_CAp-1..OUTPUT_CAP+1
        let (out, cut) = cap_output(&s);
        assert!(cut);
        assert_eq!(out.len(), OUTPUT_CAP - 1);
    }
}
