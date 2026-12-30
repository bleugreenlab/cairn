use cairn_core::execution::terminal_refs::{
    lookup_terminal_for_wake, lookup_terminal_for_wake_by_session_id, terminal_runtime_secs,
    TerminalOwner, TerminalWakeRow,
};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};
use cairn_uri::CairnResource;
use std::sync::atomic::Ordering;

use super::target::{resolve_terminal_resource_target, TerminalResourceTarget};

const UNRECOVERED_TERMINAL_REASON: &str =
    "Cairn did not recover this terminal after its runner or executor was lost";

fn reconciled_terminal_reason(row: Option<&TerminalWakeRow>) -> Option<&str> {
    match row {
        Some(row) => row.exit_reason.as_deref(),
        None => Some(UNRECOVERED_TERMINAL_REASON),
    }
}

const STALE_TERMINAL_EXIT_SECS: i64 = 24 * 60 * 60;

fn reconciled_exit_urgency(
    row: Option<&TerminalWakeRow>,
    now: i64,
) -> cairn_core::messages::queued::DeliveryUrgency {
    use cairn_core::messages::queued::DeliveryUrgency;
    match row.and_then(|row| row.exited_at) {
        Some(exited_at) if now.saturating_sub(exited_at) > STALE_TERMINAL_EXIT_SECS => {
            DeliveryUrgency::Passive
        }
        _ => DeliveryUrgency::Queue,
    }
}

fn terminal_resource_from_uri(uri: &str) -> Option<(CairnResource, String)> {
    let resource = cairn_core::execution::terminal_refs::terminal_resource(uri)?;
    let slug = match &resource {
        CairnResource::NodeTerminal { slug, .. }
        | CairnResource::TaskTerminal { slug, .. }
        | CairnResource::ProjectTerminal { slug, .. } => slug.clone(),
        _ => return None,
    };
    Some((resource, slug))
}

pub(crate) async fn reconcile_terminal_exit_wake(
    orch: &Orchestrator,
    uri: &str,
) -> Result<bool, String> {
    let Some((resource, slug)) = terminal_resource_from_uri(uri) else {
        return Ok(false);
    };
    let row = match resolve_terminal_resource_target(&orch.db.local, &resource).await {
        Ok(target) => lookup_terminal_for_wake_target(&orch.db.local, &target)
            .await
            .map_err(|error| error.to_string())?,
        Err(_) => None,
    };
    if row.as_ref().is_some_and(|row| row.status != "exited") {
        return Ok(false);
    }

    let runtime_secs = row.as_ref().and_then(|row| {
        row.exited_at
            .map(|exited| terminal_runtime_secs(row.created_at, Some(exited), row.lost_at, 0))
    });
    let retained = match row.as_ref() {
        Some(row) => retained_notice(orch, row.terminal_id.as_deref(), None).await,
        None => retained_notice(orch, None, Some(uri)).await,
    };
    cairn_core_base::terminal_wakes::route_terminal_exit_at(
        &cairn_core::attention_host::runtime(orch),
        &slug,
        uri,
        row.as_ref().and_then(|row| row.exit_code),
        runtime_secs,
        row.as_ref().and_then(|row| row.output_tail.as_deref()),
        reconciled_terminal_reason(row.as_ref()),
        retained.as_ref(),
        reconciled_exit_urgency(row.as_ref(), chrono::Utc::now().timestamp()),
    )
    .await?;
    Ok(true)
}

async fn retained_notice(
    orch: &Orchestrator,
    terminal_id: Option<&str>,
    terminal_uri: Option<&str>,
) -> Option<cairn_core_base::execution_outputs::RetainedNotice> {
    let db = &orch.db.local;
    let record = match (terminal_id, terminal_uri) {
        (Some(terminal_id), _) => {
            cairn_core_base::execution_outputs::load_for_terminal(db, terminal_id).await
        }
        (None, Some(uri)) => {
            cairn_core_base::execution_outputs::load_newest_for_terminal_uri(db, uri).await
        }
        (None, None) => Ok(None),
    };
    match record {
        Ok(record) => record.as_ref().map(Into::into),
        Err(error) => {
            tracing::warn!(%error, "could not load a terminal's retained output record");
            None
        }
    }
}

pub(crate) async fn reconcile_exited_terminal_wakes(
    orch: &Orchestrator,
    skip_uri: Option<&str>,
) -> Result<usize, String> {
    let uris = orch
        .db
        .local
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT DISTINCT source_ref FROM wake_subscriptions
                         WHERE state = 'active' AND one_shot = 1
                           AND source_kind = 'process'
                           AND fact_kinds_json LIKE '%terminal_exit%'
                           AND source_ref LIKE '%/terminal/%'",
                        (),
                    )
                    .await?;
                let mut uris = Vec::new();
                while let Some(row) = rows.next().await? {
                    uris.push(row.text(0)?);
                }
                Ok(uris)
            })
        })
        .await
        .map_err(|error| error.to_string())?;

    let mut routed = 0;
    for uri in uris {
        if skip_uri == Some(uri.as_str()) {
            continue;
        }
        match reconcile_terminal_exit_wake(orch, &uri).await {
            Ok(true) => routed += 1,
            Ok(false) => {}
            Err(error) => {
                tracing::warn!(terminal_uri = %uri, %error, "could not reconcile a terminal exit wake");
            }
        }
    }

    Ok(routed)
}

async fn lookup_terminal_for_wake_target(
    db: &LocalDb,
    target: &TerminalResourceTarget,
) -> DbResult<Option<TerminalWakeRow>> {
    let owner = match &target.job_id {
        Some(job_id) => TerminalOwner::Job {
            job_id: job_id.clone(),
        },
        None => TerminalOwner::Project {
            project_id: target.project_id.clone(),
        },
    };
    lookup_terminal_for_wake(db, &owner, &target.slug).await
}

pub async fn subscribe_terminal_exit_wake_once(
    orch: &Orchestrator,
    job_id: &str,
    slug: &str,
    uri: &str,
    row: Option<&TerminalWakeRow>,
    session_id: Option<&str>,
    created_by: &str,
) -> Result<TerminalWakeSubscriptionOutcome, String> {
    let fact_kinds =
        vec![cairn_core::internal::orchestrator::wakes::FACT_KIND_TERMINAL_EXIT.to_string()];
    cairn_core::internal::orchestrator::wakes::subscribe_one_shot(
        &orch.db.local,
        job_id,
        "process",
        Some(uri),
        Some(&fact_kinds),
        created_by,
    )
    .await?;

    // WHY: propagate the re-read's error; treating it as still running would leave
    // a wait that never resolves.
    let fresh = match session_id {
        Some(session_id) => lookup_terminal_for_wake_by_session_id(&orch.db.local, session_id)
            .await
            .map_err(|error| error.to_string())?,
        None => None,
    };
    let exited = fresh
        .as_ref()
        .filter(|row| row.status == "exited")
        .or_else(|| row.filter(|row| row.status == "exited"));
    if let Some(exit_row) = exited {
        let runtime_secs = exit_row.exited_at.map(|exited| {
            terminal_runtime_secs(exit_row.created_at, Some(exited), exit_row.lost_at, 0)
        });
        let retained = retained_notice(orch, exit_row.terminal_id.as_deref(), None).await;
        cairn_core_base::terminal_wakes::route_terminal_exit_async(
            &cairn_core::attention_host::runtime(orch),
            slug,
            uri,
            exit_row.exit_code,
            runtime_secs,
            exit_row.output_tail.as_deref(),
            exit_row.exit_reason.as_deref(),
            retained.as_ref(),
        )
        .await?;
        Ok(TerminalWakeSubscriptionOutcome::ExitAlreadyQueued)
    } else {
        Ok(TerminalWakeSubscriptionOutcome::ExitSubscribed)
    }
}

#[allow(clippy::too_many_arguments)]
pub async fn subscribe_terminal_output_wake_once(
    orch: &Orchestrator,
    job_id: &str,
    slug: &str,
    uri: &str,
    phrase: &str,
    row: Option<&TerminalWakeRow>,
    session_id: Option<&str>,
    created_by: &str,
) -> Result<TerminalWakeSubscriptionOutcome, String> {
    let sub = cairn_core::internal::orchestrator::wakes::subscribe_terminal_output_one_shot(
        &orch.db.local,
        job_id,
        uri,
        phrase,
        created_by,
    )
    .await?;

    let fresh = match session_id {
        Some(session_id) => lookup_terminal_for_wake_by_session_id(&orch.db.local, session_id)
            .await
            .map_err(|error| error.to_string())?,
        None => None,
    };
    let exited = fresh
        .as_ref()
        .filter(|row| row.status == "exited")
        .or_else(|| row.filter(|row| row.status == "exited"));
    if let Some(exit_row) = exited {
        let runtime_secs = exit_row.exited_at.map(|exited| {
            terminal_runtime_secs(exit_row.created_at, Some(exited), exit_row.lost_at, 0)
        });
        let retained = retained_notice(orch, exit_row.terminal_id.as_deref(), None).await;
        cairn_core_base::terminal_wakes::route_terminal_exit_async(
            &cairn_core::attention_host::runtime(orch),
            slug,
            uri,
            exit_row.exit_code,
            runtime_secs,
            exit_row.output_tail.as_deref(),
            exit_row.exit_reason.as_deref(),
            retained.as_ref(),
        )
        .await?;
        return Ok(TerminalWakeSubscriptionOutcome::ExitAlreadyQueued);
    }

    let live_session_id = session_id.or_else(|| row.and_then(|row| row.session_id.as_deref()));
    if let Some(session_id) = live_session_id {
        match register_terminal_output_watcher(orch, session_id, &sub.id, job_id, phrase, uri) {
            OutputWatchRegistration::AlreadyPresent { excerpt } => {
                cairn_core_base::terminal_wakes::route_terminal_output_async(
                    &cairn_core::attention_host::runtime(orch),
                    job_id,
                    &sub.id,
                    slug,
                    uri,
                    phrase,
                    excerpt.as_deref(),
                )
                .await?;
                return Ok(TerminalWakeSubscriptionOutcome::OutputAlreadyQueued);
            }
            OutputWatchRegistration::Registered => {
                return Ok(TerminalWakeSubscriptionOutcome::OutputRegistered);
            }
            OutputWatchRegistration::NotLive => {}
        }
    }

    Ok(TerminalWakeSubscriptionOutcome::OutputPersisted)
}

pub(crate) enum OutputWatchRegistration {
    AlreadyPresent { excerpt: Option<String> },
    Registered,
    NotLive,
}

pub(crate) fn register_terminal_output_watcher(
    orch: &Orchestrator,
    session_id: &str,
    subscription_id: &str,
    job_id: &str,
    phrase: &str,
    terminal_uri: &str,
) -> OutputWatchRegistration {
    let session_arc = {
        let Ok(sessions) = orch.pty_state.sessions.lock() else {
            return OutputWatchRegistration::NotLive;
        };
        match sessions.get(session_id) {
            Some(arc) => arc.clone(),
            None => return OutputWatchRegistration::NotLive,
        }
    };
    let (watchers, buffer) = {
        let Ok(session) = session_arc.lock() else {
            return OutputWatchRegistration::NotLive;
        };
        let Some(watchers) = session.output_watchers.clone() else {
            return OutputWatchRegistration::NotLive;
        };
        (watchers, session.output_buffer.clone())
    };
    if let Some(buffer) = buffer {
        let bytes: Vec<u8> = buffer
            .lock()
            .map(|b| b.iter().copied().collect())
            .unwrap_or_default();
        let text = String::from_utf8_lossy(&bytes);
        let scan = cairn_core_base::services::scan_for_phrase("", &text, phrase);
        if scan.matched_excerpt.is_some() {
            return OutputWatchRegistration::AlreadyPresent {
                excerpt: scan.matched_excerpt,
            };
        }
    }
    let outcome = match watchers.lock() {
        Ok(mut guard) => {
            if guard.iter().any(|w| w.subscription_id == subscription_id) {
                return OutputWatchRegistration::Registered;
            }
            guard.push(cairn_core_base::services::TerminalOutputWatcher {
                subscription_id: subscription_id.to_string(),
                job_id: job_id.to_string(),
                phrase: phrase.to_string(),
                carry: String::new(),
                terminal_uri: terminal_uri.to_string(),
            });
            OutputWatchRegistration::Registered
        }
        Err(_) => OutputWatchRegistration::NotLive,
    };
    outcome
}

#[derive(Clone, Debug)]
pub enum TerminalWakeSpec {
    Exit,
    Output(String),
}

impl TerminalWakeSpec {
    pub fn dry_run_suffix(&self) -> String {
        match self {
            Self::Exit => " (wake on exit)".to_string(),
            Self::Output(phrase) => format!(" (wake on output \"{phrase}\")"),
        }
    }
}

pub enum TerminalWakeSubscriptionOutcome {
    ExitSubscribed,
    ExitAlreadyQueued,
    OutputRegistered,
    OutputAlreadyQueued,
    OutputPersisted,
}

pub(super) fn ensure_lifetime_subscription(orch: &Orchestrator) {
    if orch
        .pty_state
        .lifetime_subscription_installed
        .swap(true, Ordering::SeqCst)
    {
        return;
    }
    let state = orch.pty_state.clone();
    orch.fleet
        .subscribe_resident_process_events(move |event| {
            let handler = state.lifetime_handlers.lock().ok().and_then(|handlers| {
                handlers
                    .get(&(
                        event.holder.storage_key().clone(),
                        event.process_key.clone(),
                    ))
                    .cloned()
            });
            if let Some(handler) = handler {
                handler(event);
            }
        })
        .detach();
}
