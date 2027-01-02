use super::admission::{consume_deferred_goal_terminal, is_deferred_goal_turn};
use super::host::CodexRuntime;
use super::owners::{names_a_superseded_turn, turn_id_or_cached, CodexReaderOwners};
use super::reader::ReaderContext;
use crate::agent_process::completion::{
    CodexTurnContext, ProviderInterruption, SessionLifetime, SessionTurnCompletion,
    SessionTurnOutcome, TurnFailureDisposition,
};
use crate::agent_process::process::{AgentProcessState, ProcessIdentity};
use crate::agent_process::stream::TokenCounts;
use crate::backends::codex::events::{finalize_streaming, store_codex_retry_event};
use crate::backends::codex::protocol::StreamingState;
use crate::runs::watchdog_ledger::WatchdogRetryCategory;
use cairn_models::wire::claude_stream::Usage;
use cairn_models::wire::codex_app_server::{
    classify_codex_refusal, is_selected_model_capacity_error, normalize_capacity_error,
    notification_turn_id, CodexErrorInfo, CodexTurnUsageAccumulator, Notification,
    ProviderTurnStatus,
};
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::ops::ControlFlow;
use std::sync::{Arc, Mutex};
use std::time::Instant;

pub(super) fn codex_turn_completion(
    status: ProviderTurnStatus<'_>,
    usage: Option<Usage>,
    ephemeral: bool,
    interruption: ProviderInterruption,
) -> SessionTurnCompletion {
    SessionTurnCompletion {
        outcome: match status {
            ProviderTurnStatus::Completed => SessionTurnOutcome::Completed,
            ProviderTurnStatus::Interrupted => SessionTurnOutcome::Interrupted(interruption),
            ProviderTurnStatus::Other(status) => SessionTurnOutcome::Failed {
                status: status.to_string(),
            },
        },
        usage: TokenCounts::from_optional_usage(usage.as_ref()),
        session_lifetime: if ephemeral {
            SessionLifetime::OneShot
        } else {
            SessionLifetime::Persistent
        },
    }
}

#[derive(Debug, Default, Clone)]
pub(super) struct ProviderTurnFailureState {
    pub(super) capacity_message: Option<String>,
    pub(super) terminalized: bool,
}

#[allow(clippy::too_many_arguments)]
pub(super) fn account_retired_notification(
    host: &CodexRuntime,
    msg: &Value,
    owners: &mut CodexReaderOwners,
    usage_accumulator: &mut CodexTurnUsageAccumulator,
    deferred_goal_turns: &mut HashSet<String>,
    current_turn_id: &Arc<Mutex<Option<String>>>,
    active_id: Option<&str>,
    registration: &ProcessIdentity,
    ephemeral: bool,
) -> bool {
    let (provider_turn_id, status, provider_reason) = match Notification::parse(msg) {
        Notification::TokenUsageUpdated {
            params: Some(params),
        } => {
            let usage_id = notification_turn_id(msg).or(active_id);
            let live = usage_id.is_none_or(|id| active_id == Some(id) && !owners.seen.contains(id));
            let settled = match usage_id {
                Some(id) => owners.settled_usage.get_mut(id),
                None => owners.settled_initial_usage.as_mut(),
            };
            if let Some(accumulator) = settled {
                accumulator.observe(params);
            } else if live {
                usage_accumulator.observe(params);
            }
            return false;
        }
        Notification::TurnCompleted {
            turn_id, status, ..
        } => (
            turn_id_or_cached(turn_id, current_turn_id),
            status,
            status.as_str().to_string(),
        ),
        Notification::TurnAborted { turn_id, reason } => (
            turn_id_or_cached(turn_id, current_turn_id),
            ProviderTurnStatus::from_abort_reason(reason),
            reason.to_string(),
        ),
        Notification::Error {
            turn_id,
            will_retry: false,
            ..
        } => (
            turn_id_or_cached(turn_id, current_turn_id),
            ProviderTurnStatus::Other("error"),
            "error".to_string(),
        ),
        _ => return false,
    };
    if consume_deferred_goal_terminal(deferred_goal_turns, provider_turn_id.as_deref()) {
        return false;
    }
    let Some(owner) = owners.accept(provider_turn_id.as_deref()) else {
        return false;
    };
    let usage = owners
        .take_retired_usage(provider_turn_id.as_deref())
        .unwrap_or_else(|| {
            if provider_turn_id.as_deref() == active_id {
                usage_accumulator.take_turn_usage()
            } else {
                None
            }
        });
    let cause = provider_turn_id
        .as_deref()
        .and_then(|id| host.host.take_interrupt_cause(id));
    host.host.complete(
        codex_turn_completion(
            status,
            usage,
            ephemeral,
            ProviderInterruption {
                provider_turn_id,
                provider_reason: Some(provider_reason),
                cause,
            },
        ),
        CodexTurnContext {
            accounting_only: true,
            owner,
            process_identity: registration.clone(),
            failure_disposition: TurnFailureDisposition::Unhandled,
            fatal_cause: None,
        },
    );
    true
}

fn retry_thread_matches(
    state: &AgentProcessState,
    run_id: &str,
    session_id: Option<&str>,
    thread_id: Option<&str>,
) -> bool {
    let (Some(session_id), Some(thread_id)) = (session_id, thread_id) else {
        return false;
    };
    state.processes.lock().ok().is_some_and(|processes| {
        processes.get(run_id).is_some_and(|process| {
            process.session_id() == Some(session_id)
                && process
                    .facts
                    .as_ref()
                    .and_then(|facts| facts.backend_session_id.as_deref())
                    == Some(thread_id)
        })
    })
}

#[allow(clippy::too_many_arguments)]
pub(super) fn handle_provider_error(
    context: ReaderContext<'_>,
    notification: Notification<'_>,
    ingress_index: usize,
    received: (Instant, i64),
    owners: &mut CodexReaderOwners,
    deferred_goal_turns: &HashSet<String>,
    usage_accumulator: &mut CodexTurnUsageAccumulator,
    accounting_provider_id: Option<&str>,
    provider_turn_failures: &mut HashMap<String, ProviderTurnFailureState>,
    streaming_state: &mut Option<StreamingState>,
) -> ControlFlow<()> {
    let Notification::Error {
        turn_id,
        message,
        will_retry,
        error_info,
        thread_id,
    } = notification
    else {
        return ControlFlow::Continue(());
    };
    let ReaderContext {
        host,
        emitter,
        run_id,
        session_id,
        run_db,
        current_turn_id,
        registration,
        owned_watchdog,
        ephemeral,
    } = context;
    if will_retry {
        let Some(id) = turn_id else {
            return ControlFlow::Continue(());
        };
        if is_deferred_goal_turn(deferred_goal_turns, Some(id))
            || !owners.accepts_content(&host.process_state, Some(id), current_turn_id)
            || !retry_thread_matches(&host.process_state, run_id, session_id, thread_id)
        {
            return ControlFlow::Continue(());
        }
        let Some(owner) = owners.peek(Some(id)).flatten() else {
            return ControlFlow::Continue(());
        };
        let category = if error_info == Some(CodexErrorInfo::ServerOverloaded) {
            WatchdogRetryCategory::ServerOverloaded
        } else {
            WatchdogRetryCategory::Unknown
        };
        match owned_watchdog.announce_retry(id, &owner, ingress_index as i64, category, received) {
            Ok(Some((event_id, deadline))) => {
                if category == WatchdogRetryCategory::Unknown
                    && message.is_some_and(is_selected_model_capacity_error)
                {
                    provider_turn_failures
                        .entry(id.to_owned())
                        .or_default()
                        .capacity_message = message.map(normalize_capacity_error);
                }
                store_codex_retry_event(
                    host, &owner, session_id, &event_id, id, category, deadline,
                );
            }
            Ok(None) => {}
            Err(error) => log::error!("Failed to renew Codex retry lease for {run_id}: {error}"),
        }
        return ControlFlow::Continue(());
    }
    let typed_overload = error_info == Some(CodexErrorInfo::ServerOverloaded);
    if typed_overload
        && (turn_id.is_none()
            || !retry_thread_matches(&host.process_state, run_id, session_id, thread_id))
    {
        return ControlFlow::Continue(());
    }
    let error_provider_turn_id = turn_id_or_cached(turn_id, current_turn_id);
    let message = message.unwrap_or("Unknown Codex error");
    if is_deferred_goal_turn(deferred_goal_turns, error_provider_turn_id.as_deref()) {
        log::info!(
            "Ignoring provider error for deferred Codex goal turn {:?}: {}",
            error_provider_turn_id,
            message
        );
        return ControlFlow::Continue(());
    }
    {
        let Some(owner) = owners.accept(error_provider_turn_id.as_deref()) else {
            return ControlFlow::Continue(());
        };
        if let Some(usage) = owners.take_accounting_only_usage(
            error_provider_turn_id.as_deref(),
            owner.as_ref(),
            accounting_provider_id,
            usage_accumulator,
        ) {
            host.host.complete(
                codex_turn_completion(
                    ProviderTurnStatus::Other("error"),
                    usage,
                    ephemeral,
                    ProviderInterruption {
                        provider_turn_id: error_provider_turn_id.clone(),
                        provider_reason: Some("error".to_string()),
                        cause: None,
                    },
                ),
                CodexTurnContext {
                    accounting_only: true,
                    owner,
                    process_identity: registration.clone(),
                    failure_disposition: TurnFailureDisposition::Unhandled,
                    fatal_cause: None,
                },
            );
            return ControlFlow::Continue(());
        }
        if names_a_superseded_turn(turn_id, current_turn_id) {
            log::info!(
                "Ignoring late fatal error for superseded Codex turn {:?} on run {}: {}",
                turn_id,
                run_id,
                message
            );
            return ControlFlow::Continue(());
        }
        owned_watchdog.disarm_turn(error_provider_turn_id.as_deref(), "provider_turn_error");
        if owner
            .as_ref()
            .is_some_and(|owner| !host.process_state.is_turn_owner_current(owner))
        {
            return ControlFlow::Continue(());
        }

        let already_terminalized = error_provider_turn_id
            .as_ref()
            .and_then(|turn_id| provider_turn_failures.get(turn_id))
            .is_some_and(|state| state.terminalized);
        if already_terminalized {
            return ControlFlow::Continue(());
        }
        if typed_overload && owner.is_some() {
            finalize_streaming(host, run_db, emitter, streaming_state, session_id);
            let mut completion = codex_turn_completion(
                ProviderTurnStatus::Other("error"),
                usage_accumulator.take_turn_usage(),
                ephemeral,
                ProviderInterruption::default(),
            );
            completion.outcome = SessionTurnOutcome::ServerOverloaded;
            host.host.complete(
                completion,
                CodexTurnContext {
                    accounting_only: false,
                    owner,
                    process_identity: registration.clone(),
                    failure_disposition: TurnFailureDisposition::Unhandled,
                    fatal_cause: None,
                },
            );
            if ephemeral {
                return ControlFlow::Break(());
            }
            return ControlFlow::Continue(());
        }
        if is_selected_model_capacity_error(message) {
            finalize_streaming(host, run_db, emitter, streaming_state, session_id);
            if host.host.capacity_failure(owner.as_ref()) {
                host.host.complete(
                    codex_turn_completion(
                        ProviderTurnStatus::Other("error"),
                        usage_accumulator.take_turn_usage(),
                        ephemeral,
                        ProviderInterruption::default(),
                    ),
                    CodexTurnContext {
                        accounting_only: false,
                        owner,
                        process_identity: registration.clone(),
                        failure_disposition: TurnFailureDisposition::AlreadyHandled,
                        fatal_cause: None,
                    },
                );
                if let Some(turn_id) = error_provider_turn_id {
                    let state = provider_turn_failures.entry(turn_id).or_default();
                    state.capacity_message = Some(normalize_capacity_error(message));
                    state.terminalized = true;
                }
                if ephemeral {
                    return ControlFlow::Break(());
                }
                return ControlFlow::Continue(());
            }
        }
        if let Some(refusal) = classify_codex_refusal(error_info, Some(message)) {
            finalize_streaming(host, run_db, emitter, streaming_state, session_id);
            if host.host.provider_refusal(owner.as_ref(), &refusal) {
                host.host.complete(
                    codex_turn_completion(
                        ProviderTurnStatus::Other("error"),
                        usage_accumulator.take_turn_usage(),
                        ephemeral,
                        ProviderInterruption::default(),
                    ),
                    CodexTurnContext {
                        accounting_only: false,
                        owner,
                        process_identity: registration.clone(),
                        failure_disposition: TurnFailureDisposition::AlreadyHandled,
                        fatal_cause: None,
                    },
                );
                if let Some(turn_id) = error_provider_turn_id {
                    provider_turn_failures
                        .entry(turn_id)
                        .or_default()
                        .terminalized = true;
                }
                if ephemeral {
                    return ControlFlow::Break(());
                }
                return ControlFlow::Continue(());
            }
        }
        log::error!("Codex fatal error: {}", message);
        finalize_streaming(host, run_db, emitter, streaming_state, session_id);
        if owner
            .as_ref()
            .is_some_and(|owner| !host.process_state.is_turn_owner_current(owner))
        {
            return ControlFlow::Continue(());
        }
        let fatal_cause = format!("Codex error: {}", message);
        host.host.error(&fatal_cause);

        if let Some(turn_id) = error_provider_turn_id.as_deref() {
            host.host.take_interrupt_cause(turn_id);
        }
        host.host.complete(
            codex_turn_completion(
                ProviderTurnStatus::Other("error"),
                usage_accumulator.take_turn_usage(),
                ephemeral,
                ProviderInterruption::default(),
            ),
            CodexTurnContext {
                accounting_only: false,
                owner,
                process_identity: registration.clone(),
                failure_disposition: TurnFailureDisposition::DiagnosticRecorded,
                fatal_cause: Some(fatal_cause),
            },
        );
        if let Some(turn_id) = error_provider_turn_id {
            provider_turn_failures
                .entry(turn_id)
                .or_default()
                .terminalized = true;
        }
        if ephemeral {
            return ControlFlow::Break(());
        }
    }
    ControlFlow::Continue(())
}
