use cairn_core::internal::fleet::ResidencyRoutesFleetExt as _;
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

const OUTPUT_CAP: usize = 64 * 1024;

#[derive(Debug, Deserialize)]
pub struct ReplResponse {
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(default)]
    pub value: Option<String>,
    #[serde(default)]
    pub error: Option<String>,
    #[serde(default)]
    pub stdout: String,
    #[serde(default)]
    pub stderr: String,
    #[serde(default)]
    pub note: Option<String>,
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

enum ReplSendResult {
    Response(ReplResponse),
    Timeout,
    Dead,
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
            orch.residency_ports().as_ref(),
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

pub fn create_hint(slug: &str) -> String {
    format!(
        "Create it: write cairn:~/repl/{slug} {{interpreter:\"python\", deps:[\"pandas\"]}} \
         (interpreter python | typescript; deps preloads python packages via uv)"
    )
}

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
            // WHY: read the death before the stop, whose own exit would
            // otherwise be blamed for it.
            let reason = session
                .death_reason()
                .map(|reason| format!(" {reason}"))
                .unwrap_or_default();
            // WHY: a close and recreate during the send may have registered a
            // new generation under this slug; `remove_if` spares it.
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
    if let Some(vars) = bindings.as_deref() {
        // WHY: generation-fenced, so a resume during the settle does not inherit
        // bindings its empty interpreter lacks.
        if let Err(error) =
            store::set_bindings(&orch.db.local, &session.repl_id, session.generation, vars).await
        {
            tracing::warn!(%error, slug, "failed to record REPL bindings");
        }
    }
    emit_exchange_change(orch);
    if session_ended {
        if let Some(reason) = exit_reason {
            // WHY: `stop_and_release` yields, so a resume may already hold the
            // next generation; the fence makes this update match no row.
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
        let mut s = "x".repeat(OUTPUT_CAP - 1);
        s.push('\u{20AC}');
        let (out, cut) = cap_output(&s);
        assert!(cut);
        assert_eq!(out.len(), OUTPUT_CAP - 1);
    }
}
